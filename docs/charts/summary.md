# CoinGecko market snapshot — analytics summary

Snapshot date: **2026-12-10** · snapshots in database: 2 (2026-11-26 → 2026-12-10) · generated 2026-12-10 07:25 UTC by `python -m src.analytics`.

## Key numbers

| Metric | Value |
|---|---:|
| Coins tracked | 300 |
| Total market cap | $1.82T |
| Total 24h volume | $153B |
| Top-10 share of market cap | 88.6% |
| Bitcoin (BTC) dominance | 53.5% |
| Median 24h change | +1.40% |
| Market-cap-weighted 24h change | +2.33% |
| Gainers vs losers (24h) | 240 up / 50 down / 10 flat |
| Biggest 24h gainer | Bitway (BTW) +24.90% |
| Biggest 24h loser | Falcon Finance (FF) −11.71% |
| Likely stablecoins | 48 coins, $284B market cap |

## Top 10 by market cap

| Rank | Coin | Symbol | Price | Market cap | Share | 24h | 7d | 24h volume |
|---:|---|---|---:|---:|---:|---:|---:|---:|
| 1 | Bitcoin | BTC | $48,500 | $976B | 53.5% | +2.61% | −14.14% | $41.8B |
| 2 | Ethereum | ETH | $1,483 | $181B | 9.9% | +4.67% | −6.17% | $14.3B |
| 3 | Tether | USDT | $0.9996 | $172B | 9.4% | +0.03% | +0.09% | $58.3B |
| 4 | USDC | USDC | $0.9998 | $69.9B | 3.8% | +0.01% | +0.05% | $17.5B |
| 5 | BNB | BNB | $449.94 | $59.2B | 3.2% | +1.25% | −16.57% | $889M |
| 6 | XRP | XRP | $0.8139 | $51.9B | 2.8% | +3.67% | −9.46% | $2.00B |
| 7 | Solana | SOL | $60.68 | $36.0B | 2.0% | +2.24% | −10.22% | $3.99B |
| 8 | Figure Heloc | FIGR_HELOC | $1.04 | $29.0B | 1.6% | −1.83% | −1.40% | $88.8M |
| 9 | TRON | TRX | $0.2716 | $25.8B | 1.4% | +1.06% | −5.90% | $343M |
| 10 | Hyperliquid | HYPE | $62.85 | $14.9B | 0.8% | +6.29% | +2.70% | $1.09B |

## Day-over-day (2026-11-26 → 2026-12-10)

- Total market cap: $2.14T → $1.82T (−14.56%)
- Coins in both snapshots: 286; entered the list: 14; dropped out: 14
- Coins whose rank changed: 267

| Direction | Coin | Rank before | Rank now | Positions | Market cap change |
|---|---|---:|---:|---:|---:|
| Climbed | OnRe Tokenized Reinsurance (ONYC) | 261 | 128 | +133 | +182.04% |
| Climbed | SOON (SOON) | 275 | 175 | +100 | +78.69% |
| Climbed | MimbleWimbleCoin (MWC) | 294 | 212 | +82 | +50.63% |
| Climbed | Nest BlackOpal LiquidStone II Vault (NOPAL) | 228 | 163 | +65 | +51.21% |
| Climbed | Ozapay (OZA) | 306 | 249 | +57 | +19.64% |
| Fell | World Liberty Financial (WLFI) | 56 | 148 | −92 | −85.05% |
| Fell | EigenCloud (prev. EigenLayer) (EIGEN) | 219 | 280 | −61 | −34.16% |
| Fell | Plasma (XPL) | 143 | 195 | −52 | −47.54% |
| Fell | Compound (COMP) | 165 | 215 | −50 | −37.32% |
| Fell | Jito (JTO) | 199 | 246 | −47 | −32.36% |

## Charts

- [01_top15_market_cap.png](01_top15_market_cap.png) — top 15 coins by market cap (log scale)
- [02_change_24h_distribution.png](02_change_24h_distribution.png) — distribution of 24h % changes with median
- [03_gainers_vs_losers_24h.png](03_gainers_vs_losers_24h.png) — top 10 gainers vs top 10 losers over 24h
- [04_market_cap_concentration.png](04_market_cap_concentration.png) — top-10 vs rest share + cumulative share curve
- [05_volume_vs_market_cap.png](05_volume_vs_market_cap.png) — 24h volume vs market cap, log-log, stablecoins highlighted
- [06_fdv_dilution_top20.png](06_fdv_dilution_top20.png) — FDV / market cap ratio for the top 20
- [07_rank_movers.png](07_rank_movers.png) — biggest rank climbers/fallers 2026-11-26 → 2026-12-10
- [08_total_market_cap_trend.png](08_total_market_cap_trend.png) — total market cap per snapshot date

## Notes

- `change_*` columns are stored as percentages (4.17 = +4.17 %); money columns are USD.
- Stablecoin heuristic (same as Q5 in `sql/queries.sql`): price within $0.98–$1.02, |24h| < 0.5% and |7d| < 1.0%. It also catches tokenised funds quoted at a flat $1.00.
- Data quality on this snapshot: 0 NULL values in metric columns, 25 coins with zero 24h volume, 1 coin(s) with FDV below market cap.
