# Jajan Options Value — defined-risk options bot for predicted-options-all-week-01

[![make.fun](https://make.fun/badge/predicted-options-all-week-01.svg)](https://make.fun/bounty/predicted-options-all-week-01)
[![rank](https://make.fun/badge/predicted-options-all-week-01/jajanb923-netizen/predicted-options-all-week-01/rank.svg)](https://make.fun/bounty/predicted-options-all-week-01)
[![reward](https://make.fun/badge/predicted-options-all-week-01/jajanb923-netizen/predicted-options-all-week-01/reward.svg)](https://make.fun/bounty/predicted-options-all-week-01)

Entry for the make.fun bounty: https://make.fun/bounty/predicted-options-all-week-01

Jajan Options Value races live paper options on predicted.gg across five
NYSE sessions. Scoring is MPPM at gamma = 10, which punishes variance
about five times harder than it rewards mean return — and options add
theta decay and wide spreads — so the strategy is small and defined-risk:

- **Main book:** long premium only, never short options, on Deribit
  USDC BTC/ETH contracts near the money on the liquid 29 Jan 2027
  expiry. Direction follows multi-timeframe momentum (call up, put
  down); entry requires a spread ≤ 3.5% of premium and |delta| 0.35–0.65.
- **Size:** premium at risk ≤ 1.2% of equity per underlying, ≤ 2.5%
  total, so even a total premium wipeout is a survivable split.
- **Exits:** +35% premium take-profit, -30% premium stop, signal flip,
  48h max hold, and split locks (+0.50% / -0.70% / 0.45% drawdown)
  flatten everything. All flat before the deadline.
- **US listed anchor:** one SPY option round trip (1 contract, expiry
  ≥ 15 Jan 2027, strike nearest spot, verified against the instrument
  list) inside a regular NYSE session, so the window signs on the NYSE
  trading-day grid instead of the 365-day UTC grid.
- **Hard gates:** chunked orders tagged `mf1.<commit8>.<n>` with a
  persistent crash-safe counter clear the ≥10 fills and ≥80% tagged
  gates; a late fallback guarantees fills if momentum never fired.
- **Robustness:** HTTP retries with backoff; ambiguous order posts
  reconcile against the server order list; state persists atomically.

- `main.py` — sandbox entrypoint; copies `PREDICTED.json` to `/output`.
- `strategy.py` — the live bot (API key from the local environment only,
  never committed). `python3 strategy.py --selftest` runs offline tests.
- `PREDICTED.json` — bind-by-receipt linking this entry to the fresh
  predicted.gg agent.
- `previous-edition-notes.md` — lessons carried over from earlier races.

Paper trading only; no real funds move.
