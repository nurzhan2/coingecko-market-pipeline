# Шпаргалка к защите: CoinGecko market pipeline

Курс «Data Collection and Preparation», КБТУ. Состояние кода на 2026-12-10.
Подробности смотри в `docs/architecture.md` и `docs/adr/0001–0006`.

Пайплайн одной фразой: каждый день Selenium снимает топ-300 монет с coingecko.com. Pandas их чистит, quality gate проверяет, затем идемпотентный upsert кладёт их в SQLite. Запускает всё Airflow 3. Есть альтернативный вход через Kafka (at-least-once плюс идемпотентная запись) и аналитика: SQL views, графики и Streamlit.

---

## 1. План доклада на 10 минут

| Время | Что говорить | Что показать |
|---|---|---|
| 0:00–1:00 | **Задача.** Ежедневная история рынка: топ-300 монет, цена, изменения 1h/24h/7d/30d, объём, капитализация, FDV. У CoinGecko нет удобной выгрузки истории топа, а сайт динамический и закрыт Cloudflare. | главная coingecko.com |
| 1:00–2:30 | **Архитектура.** scrape → clean → validate → load → report. Raw CSV хранятся отдельно, поэтому любой день можно переиграть. Airflow оркестрирует, Kafka служит альтернативным входом. Это ETL. | диаграмма из `docs/architecture.md` §2 |
| 2:30–4:00 | **Сбор динамики.** Headless Chrome, explicit waits (сначала Cloudflare, потом ≥ 100 строк), прокрутка, ожидание стабильного числа строк, атрибуты `data-sort`, retry с backoff, debug-скриншоты. | `src/scraper.py`: `open_url`, `parse_row` |
| 4:00–5:00 | **Очистка и качество.** Нормализация, типы, пропуски, дубли. Quality gate различает hard failures и warnings. | `src/cleaner.py`, `src/quality.py`, вывод `python -m src.quality` |
| 5:00–6:30 | **Хранилище.** Измерение `coins` и факт `market_snapshots`, PK `(coin_id, snapshot_date)`, upsert, а значит перезапуск безопасен. Индексы, views с оконными функциями. | `sql/schema.sql`, `sql/views.sql`, повторный прогон с тем же числом строк |
| 6:30–8:00 | **Airflow.** TaskFlow DAG `@daily`, retries=2, таймаут scrape 10 мин, `catchup=False`, через XCom идут только пути. | скриншоты `docs/assets/`, граф DAG |
| 8:00–9:00 | **Kafka.** Ключ — slug, 3 партиции, consumer group. Commit идёт после записи в БД, плохие сообщения уходят в DLQ. | `src/streaming/consumer.py` (`process_batch`) |
| 9:00–10:00 | **Результаты и выводы.** 300 монет, $2.14T, доля топ-10 89.5%, доминация BTC 56.9% (`docs/charts/summary.md`). Тестов 150+ (`pytest -q`). Живой прогон DAG 2026-12-10 прошёл успешно (`docs/airflow_logs/dag_test_2026-12-10.log`, `DAG RUN STATE: success`, ~159 с). Что поменял бы при росте: Postgres, S3, Great Expectations, k8s. | `docs/charts/*.png`, дашборд |

---

## 2. Сценарий живой демонстрации

Всё запускается в WSL Ubuntu. Демо безопасно: отдельная БД в `/tmp`, сеть и Chrome не нужны, кроме необязательного шага 7.

```bash
cd /home/user/coingecko-market-pipeline
source venv/bin/activate

# 1. Тесты: без сети, Chrome и брокера (~3 c)
pytest -q

# 2. Пайплайн без скрапинга, в новую БД: создаётся схема, грузится 300 строк
python -m src.pipeline --skip-scrape --raw data/raw/2026-11-26.csv --db /tmp/demo.db
#   в логе: [clean] done: 300 rows in, 300 rows out (0 dropped) ... [validate] passed ...
#           [load] done: market_snapshots 0 -> 300 rows (300 new, 0 updated in place)

# 3. Идемпотентность: тот же день ещё раз, число строк не меняется
python -m src.pipeline --skip-scrape --raw data/raw/2026-11-26.csv --db /tmp/demo.db
#   в логе: market_snapshots 300 -> 300 rows (0 new, 300 updated in place)
sqlite3 /tmp/demo.db "SELECT snapshot_date, COUNT(*) FROM market_snapshots GROUP BY 1;"

# 4. Quality gate отдельно: отчёт, hard failures и warnings
python -m src.quality data/clean/2026-11-26.csv

# 5. Схема, view и оконная функция
sqlite3 /tmp/demo.db ".tables"
sqlite3 -header -column /tmp/demo.db "SELECT rank, name, symbol, price, market_share_pct FROM v_latest_market ORDER BY rank LIMIT 5;"
sqlite3 -header -column /tmp/demo.db "SELECT * FROM v_market_daily;"
sqlite3 -header -column /tmp/demo.db < sql/queries.sql | head -40

# 5b. Аудит: два прогона, оба success, счётчики 300/300/300, проверки качества
sqlite3 -header -column /tmp/demo.db "SELECT run_no, run_id, status, duration_sec, rows_raw, rows_clean, rows_loaded, checks_total, checks_failed, errors_failed FROM v_run_history;"

# 6. Дашборд (http://localhost:8501)
COINGECKO_DB=/tmp/demo.db streamlit run app/dashboard.py

# 7. (необязательно, нужен Chrome и сеть, ~1–2 мин) живой скрапинг с видимым окном
CG_HEADLESS=false CG_PAGES=1 python -m src.scraper
```

**Airflow** (UI на http://localhost:8080; если не успеваешь, покажи скриншоты из `docs/assets/`):
```bash
make airflow        # = AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags AIRFLOW__CORE__LOAD_EXAMPLES=False airflow standalone
# в UI: DAG coingecko_market_pipeline → Graph → Trigger → логи задачи validate
# или прогон одной командой без планировщика (скрапинг будет живой):
AIRFLOW__CORE__DAGS_FOLDER=$PWD/dags airflow dags test coingecko_market_pipeline
```

**Kafka** (нужен Docker):
```bash
docker compose up -d                 # брокер, kafka-init (создаёт топики), Kafka UI на http://localhost:8085
python -m src.streaming.admin        # идемпотентно: топики уже есть, это нормально
python -m src.streaming.producer --from-csv data/raw/2026-11-26.csv
python -m src.streaming.consumer --idle-timeout 15 --db /tmp/stream.db
sqlite3 /tmp/stream.db "SELECT COUNT(*) FROM market_snapshots;"   # 300
# повтор: новый consumer group читает топик с начала, строк всё равно 300
KAFKA_GROUP_ID=replay python -m src.streaming.consumer --idle-timeout 15 --db /tmp/stream.db
```
`make produce` не использовать: он вызывает producer без `--from-csv` или `--scrape`, и argparse падает.

---

## 3. Вероятные вопросы и короткие ответы

### Сбор данных

**1. Почему Selenium, а не requests + BeautifulSoup?**
Таблицу рисует JavaScript, и сайт стоит за Cloudflare. На обычный GET приходит либо страница «Just a moment…», либо разметка без данных. Selenium запускает настоящий Chrome, тот выполняет JS и проходит JS-проверку Cloudflare так же, как обычный браузер. CAPTCHA мы не обходим. См. `src/scraper.py`, `docs/adr/0001`.

**2. Как обрабатывается динамический контент?**
В `scraper.open_url` пять шагов:
1. `driver.get` со стратегией `eager`.
2. `wait_for_cloudflare`: `WebDriverWait` ждёт, пока из title уйдёт «Just a moment».
3. Explicit wait, пока в `table tbody tr` не станет ≥ 100 строк.
4. `scroll_to_bottom`: прокрутка по одному экрану, пока высота страницы растёт. Это нужно для lazy-loading и IntersectionObserver.
5. `wait_for_stable_count`: число строк должно совпасть 3 раза подряд.

**3. Explicit wait против implicit wait и `time.sleep`?**
`sleep` ждёт фиксированное время: либо слишком долго, либо не хватает. Implicit wait действует глобально и только на поиск элемента. Explicit wait (`WebDriverWait(...).until(условие)`) опрашивает конкретное условие до таймаута (у нас 30 с) и сразу продолжает, когда оно выполнено. `sleep` остался только как вежливая пауза в 2 с между страницами и как шаг прокрутки.

**4. Зачем атрибуты `data-sort`?**
В ячейке видно отформатированное `$1.22T` или `4.2%`: точность потеряна, формат зависит от локали. В `data-sort` лежит сырое число, по которому сайт сам сортирует таблицу. Это полная точность без парсинга (`scraper.COLS`, `cell_value`).

**5. Что будет, если страница не загрузилась или Chrome упал?**
`run_with_retry` даёт 3 попытки на страницу с паузами 5 с и 10 с. Если драйвер умер, он перезапускается. На каждой неудачной попытке сохраняются скриншот и HTML в `data/debug/`. Страница, упавшая все 3 раза, пропускается. Если строк нет совсем, `RuntimeError`, и тогда задачу перезапускает Airflow (`retries=2`). `Browser` как context manager всегда закрывает Chrome.

**6. Как получаем slug и зачем он нужен?**
Из ссылки монеты `/en/coins/<slug>` (`slug_from_href`). Это стабильный натуральный ключ. Имя и тикер могут поменяться, тикеры бывают неуникальны, а slug нет.

**7. Как сделано вежливое отношение к серверу?**
Пауза 2 с между страницами, всего 3 страницы в день, картинки отключены (`imagesEnabled=false`). Стратегия `eager` не тянет рекламу.

### Очистка (`src/cleaner.py`)

**8. Какие шаги очистки и зачем?**
1. `name`: strip и схлопывание пробелов. `symbol`: upper. `slug`: lower. Это единый формат для ключей и джойнов.
2. Пустые строки становятся NA, иначе `dropna` их не поймает.
3. Числа приводятся через `pd.to_numeric(errors="coerce")`: мусор становится NaN, а не падением.
4. `rank` приводится к `Int64` (nullable integer).
5. `scraped_at` переводится в UTC datetime, из него получается `snapshot_date`.
6. Удаляются строки без slug, price или rank и строки с price ≤ 0.
7. Дедупликация по slug: сортировка по rank, остаётся лучший.

**9. Типы данных?**
В raw всё строки: скрапер пишет текст, и это осознанно. Приведение типов происходит в cleaner. В БД: `INTEGER` для rank и id, `REAL` для денег и процентов, `TEXT` в ISO-8601 для дат (строки так сортируются правильно и работают с `date()` и `julianday()`). `Int64` вместо `int64` нужен, потому что обычный int в pandas не умеет NaN.

**10. Как обрабатываются пропуски?**
Ключевые поля (slug, price, rank) без значения означают, что строка удаляется: без них она бесполезна и нарушит PK или CHECK. Необязательные поля (change_*, volume, market_cap, fdv) остаются NULL, потому что CoinGecko для некоторых монет показывает «-». Заполнять их нулём или средним значило бы исказить данные. При загрузке NaN превращается в SQL NULL (`loader._py`).

**11. Как обрабатываются дубли?**
Три уровня:
- cleaner: `drop_duplicates("slug")`, остаётся лучший rank;
- quality gate: hard rule на уникальность slug и rank;
- БД: PK `(coin_id, snapshot_date)` и `UNIQUE(slug)`, поэтому повторная загрузка обновляет строку, а не добавляет новую.

**12. Почему `snapshot_date` берётся из UTC?**
Airflow работает в UTC, а дата снимка — часть первичного ключа. Если считать по локальному времени (+05:00), один и тот же прогон около полуночи мог бы получить разную дату.

### Качество данных (`src/quality.py`)

**13. Как устроен quality gate?**
Это отдельная задача `validate` между clean и load. `check(df)` собирает отчёт, `validate()` пишет его в лог и бросает `ValueError` при hard failure, и тогда `load` не выполняется.
- **Hard rules:** ≥ 200 строк, уникальные slug и rank, price > 0, есть колонки rank, slug и price.
- **Soft rules (warnings):** пропуски в рангах, доля нулевого объёма больше 20%, market_cap заполнен меньше чем у 95%, market_cap > fdv, |change_24h| > 100%, несколько дат в одном файле.

**14. Почему не всё делать hard?**
Реальный рынок шумный: дыры в рангах, памп на +548% (A7A5 в нашем снимке), монеты с нулевым объёмом. Пайплайн падал бы каждый день. Hard rules ловят поломку скрапера (смена вёрстки, пустая страница). Soft rules видны в логе и не блокируют прогон.

**15. Какие измерения качества данных покрыты?**
| Измерение | Чем покрыто |
|---|---|
| Completeness | ≥ 200 строк, null counts, доля заполненного market_cap |
| Validity | price > 0, CHECK в БД, типы |
| Uniqueness | slug и rank, PK |
| Consistency | market_cap ≤ fdv, одна дата в файле |
| Timeliness | ежедневный запуск, `snapshot_date`, `days_since_prev` во view |

Accuracy (сверку со вторым источником) мы не проверяем, это честное ограничение.

### Хранилище (`sql/schema.sql`, `src/loader.py`)

**16. Как спроектирована схема? Какие ключи?**
Звезда. Измерение `coins(id PK, slug UNIQUE, name, symbol)`, факт `market_snapshots`, PK `(coin_id, snapshot_date)`. Гранулярность: одна монета за один день. `id` — суррогатный ключ (компактный FK), slug — натуральный. Ещё есть таблицы `categories` и `category_snapshots`, мост `coin_categories` (связь многие-ко-многим с датой) и аудит `pipeline_runs` и `quality_results`.

**17. Что такое идемпотентность и как она достигается?**
Повторный запуск даёт тот же результат, что и одиночный. Загрузка того же дня обновляет 300 строк на месте, а не добавляет ещё 300. Достигается так: PK `(coin_id, snapshot_date)` плюс upsert и транзакция `with conn:`, где либо всё, либо ничего. Это проверяют тесты `tests/test_loader.py::test_load_is_idempotent` и `test_run_on_real_clean_csv_is_idempotent`. Для Airflow это критично: retry и ручной rerun безопасны.

**18. Как работает upsert?**
```sql
INSERT INTO market_snapshots (...) VALUES ((SELECT id FROM coins WHERE slug=?), ...)
ON CONFLICT(coin_id, snapshot_date) DO UPDATE SET price = excluded.price, ...
```
Сначала upsert `coins` по slug (переименование обновляет имя, id сохраняется), потом снапшоты. В версии 0.1.0 был `INSERT OR REPLACE`. Мы его заменили, потому что REPLACE удаляет и вставляет заново (новый rowid, срабатывают ON DELETE), а `DO UPDATE` обновляет строку на месте.

**19. Какие индексы и зачем?**
- PK `(coin_id, snapshot_date)`: история монеты, и он же даёт порядок для `LAG() OVER (PARTITION BY coin_id ORDER BY snapshot_date)`.
- `idx_snapshots_date_rank (snapshot_date, rank)`: «последний день» и «топ-N за день» без сортировки. По правилу левого префикса он же обслуживает `WHERE snapshot_date = ?`. Старый индекс `idx_shapshot_date` (с опечаткой в имени) стал лишним и удаляется.
- Индексы на категориях и на `pipeline_runs(started_at)`.

**20. Views и оконные функции?**
См. `sql/views.sql`.
- `v_latest_market`: `SUM(market_cap) OVER ()`, доля рынка каждой монеты.
- `v_coin_daily_change`: `LAG()`, изменение ранга и цены к предыдущему снимку.
- `v_market_daily`: `ROW_NUMBER()` для топ-10 по капитализации внутри дня, затем `LAG()` по агрегатам.
- `v_category_latest`: `RANK()` по 24h.
- `v_run_history`: накопительный процент успешных прогонов.

Отличие от GROUP BY: оконная функция не схлопывает строки, каждая строка получает вычисленную колонку.

**21. Почему SQLite, а не Postgres?**
300 строк в день, один писатель, ноль администрирования, один файл, который легко сдать. Транзакционный DDL и оконные функции есть. Синтаксис `ON CONFLICT` тот же, что в Postgres, так что переезд почти механический. Для конкурентного доступа включены WAL, busy timeout 30 с и read-only подключения у дашборда и отчёта. При росте объёмов перешли бы на Postgres (`docs/adr/0002`).

**22. Нормализация?**
1НФ: атомарные значения, у `top_coins` в CSV разделитель `|`, но в БД он разложен в мост `coin_categories`. 2НФ и 3НФ: name и symbol зависят только от монеты и лежат в `coins`, а не повторяются в каждом снимке. Факт содержит только меры за день. Это нормализованная звезда, денормализацию для отчётов делают views.

### Airflow (`dags/coingecko_dag.py`)

**23. DAG, task, operator, TaskFlow: в чём разница?**
- **DAG** — граф задач без циклов с расписанием.
- **Task** — узел графа, экземпляр оператора.
- **Operator** — шаблон работы (`PythonOperator`, `BashOperator`).
- **TaskFlow** (`@dag`, `@task`) — декораторы над обычными функциями. Возвращаемое значение автоматически уходит в XCom, а зависимости задаются вызовами функций: `report(load(validate(clean(scrape()))))`. Без `>>` и `xcom_pull`.

**24. Что такое XCom и что мы через него передаём?**
Это небольшие сообщения между задачами, хранятся в метабазе Airflow. Мы передаём только пути к файлам (строки), а `report` возвращает `{total_rows, latest_date}`. DataFrame в XCom не кладём: он большой и метабаза для этого не предназначена.

**25. Retries, schedule, start_date, catchup?**
- `retries=2`, `retry_delay=5 мин`: до 3 попыток на задачу. У `scrape` дополнительно `execution_timeout=10 мин`, чтобы зависший Chrome не занимал слот.
- `schedule="@daily"` = cron `0 0 * * *` UTC. В Airflow 3 пресет по умолчанию работает как CronTriggerTimetable: запуск в 00:00 UTC, `logical_date` равен моменту запуска.
- `start_date=2026-11-26`: с этой даты DAG может планироваться.
- `catchup=False`: пропущенные дни не догоняются, потому что скрапинг всегда показывает текущий рынок, а прошлое так не получить. Пропуск будет виден в `days_since_prev`.

**26. Где логи и как отследить прогон?**
- **В UI:** Task Instance → Logs.
- **На диске:** `~/airflow/logs/dag_id=coingecko_market_pipeline/run_id=.../task_id=<task>/attempt=<n>.log`.
- **Что пишется:** каждый шаг ставит префикс `[scrape]`, `[clean]` и так далее, пишет число строк на входе и выходе и полный отчёт качества. В каждой строке есть `[run_id]` (`src/logging_config.py`), и `setup_logging()` в Airflow не трогает его хендлеры. CLI пишет те же строки, потому что вызывает те же функции `src/pipeline.py`.
- **Аудит в БД:** каждый прогон попадает в `pipeline_runs` (`cli__…` или `airflow__<run_id>`, статус, счётчики, ошибка), а проверки качества в `quality_results`. Упавшую задачу помечает `on_failure_callback`. Смотреть через `SELECT * FROM v_run_history`.

**27. Зачем задачи импортируют код внутри функции?**
Планировщик часто перечитывает файл DAG. Импорт Selenium на верхнем уровне замедлял бы парсинг и требовал бы Chrome на машине планировщика. Тест `test_dag_module_importable_directly` проверяет, что `src.scraper` при парсинге не импортируется.

### Kafka (`src/streaming/`)

**28. Topic, partition, key, consumer group, offset?**
- **Topic** — именованный лог событий: `coingecko.market.raw` и `coingecko.market.dlq`.
- **Partition** — упорядоченная часть топика, единица параллелизма (у raw их 3).
- **Key** — по хешу ключа выбирается партиция. Ключ у нас slug, поэтому все события одной монеты попадают в одну партицию и идут по порядку.
- **Consumer group** (`sqlite-loader`) — группа читателей, каждая партиция читается одним участником группы.
- **Offset** — позиция в партиции. Commit offset означает «до сюда обработано».

**29. Почему at-least-once и как не получить дубли?**
`enable.auto.commit=false`. Порядок в `consumer.process_batch`:
1. валидация;
2. `cleaner.clean` и `loader.load` в одной транзакции;
3. отправка в DLQ и ожидание ack;
4. только после этого commit offset.

Если процесс упадёт до commit, Kafka доставит батч заново: потерь нет, возможен повтор. Повтор безвреден, потому что запись идемпотентна (upsert по `(coin_id, snapshot_date)`). В итоге получается effectively-once без транзакций Kafka, которые всё равно не охватывают SQLite. Producer дополнительно настроен с `enable.idempotence=true` и `acks=all`.

**30. Что такое DLQ и зачем она нужна?**
Dead-letter queue — топик для «ядовитых» сообщений: битый JSON, не проходит pydantic-схему, неизвестная `schema_version`. В DLQ уходит ошибка, исходные байты, партиция и offset, хранится 30 дней. Offset таких сообщений коммитится вместе с хорошими, поэтому партиция не застревает. Без DLQ было бы два варианта: вечное падение на одном сообщении или молчаливая потеря.

### Тестирование и теория

**31. Стратегия тестирования?**
150+ тестов в pytest, без сети, Chrome и брокера.
- Юнит-тесты на синтетических фреймах: фикстуры `make_raw` и `make_clean` в `tests/conftest.py`.
- Тесты на реальном файле `data/raw/2026-11-26.csv`: чистится ровно до 300 строк, проходит gate.
- Тесты loader на временной SQLite: идемпотентность, NULL, CHECK.
- Структура DAG через DagBag: 5 задач, линейный порядок, `@daily`, retries, таймаут.
- Streaming через фейковые producer и consumer (Protocol): commit после записи, DLQ.
- Config и logging.

Скрапер исключён из coverage: его проверяют вручную, потому что нужен живой сайт.

**32. ETL или ELT? У нас что?**
ETL: трансформация (очистка и валидация) идёт в Python до загрузки, в хранилище попадают только чистые типизированные данные. ELT сначала грузит сырое в хранилище и трансформирует уже там через SQL, dbt. Элемент ELT у нас тоже есть: аналитика (views, оконные функции) считается внутри БД, а raw CSV хранятся для повторной обработки.

**33. Структурированные и полуструктурированные данные?**
- Структурированные: фиксированная схема, таблицы SQLite и CSV с контрактом колонок.
- Полуструктурированные: есть структура, но нет жёсткой схемы. Это HTML страницы (теги и атрибуты), JSON-сообщения в Kafka (envelope и payload) и `details` в `quality_results`.
- Неструктурированные: текст, картинки. Скриншоты в `data/debug/`.

Наш путь: полуструктурированный HTML превращается в структурированную таблицу.

---

## 4. Слабые места: лучше назвать самому

- Конфиг через `get_settings()` подключён только к `pipeline`, `loader` и `quality`. Скрапер (`ScraperConfig`, переменные `CG_PAGE_LOAD_TIMEOUT` и другие), cleaner (свой `DATA_DIR`), Kafka (`KAFKA_*`) и дашборд (`COINGECKO_DB`) читают свои переменные. Часть имён из `.env.example`, например `CG_PAGE_TIMEOUT_S`, на скрапер пока не влияет.
- В Airflow-прогоне `pipeline_runs` получает только `rows_loaded`, без `rows_raw` и `rows_clean`, поэтому `rows_dropped` в `v_run_history` для таких прогонов пустой. В CLI заполняются все счётчики.
- Категории (`src/categories_scraper.py`) запускаются вручную, в DAG их нет.
- Путь через Kafka проходит cleaner, но не batch quality gate: правила на уровне батча (≥ 200 строк) к потоку неприменимы.
- Один брокер, RF=1, SQLite с одним писателем: это демо-масштаб. Что изменить при росте, см. `docs/architecture.md` §7.
