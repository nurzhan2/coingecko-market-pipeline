"""Event-streaming layer for the CoinGecko pipeline (Apache Kafka).

Flow::

    scraper.scrape() --> producer.publish_rows() --> topic coingecko.market.raw (3 partitions)
        --> consumer group "sqlite-loader" --> cleaner.clean() --> loader.load() --> SQLite
                                           \\-> coingecko.market.dlq (invalid messages)

Modules:
    config    -- settings read from environment variables (one place for all knobs)
    schemas   -- pydantic models: the message contract (Envelope + MarketTick)
    producer  -- publish scraped rows, keyed by coin slug
    consumer  -- micro-batching consumer, manual offset commits after the DB write
    admin     -- idempotent topic creation

The Kafka client library (confluent-kafka) is imported lazily inside the factory
functions, so the business logic and the unit tests do not need a broker - or even
the library - to run.
"""
