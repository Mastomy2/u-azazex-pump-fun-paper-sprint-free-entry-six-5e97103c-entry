# Pump.fun Paper Sprint entry

[![make.fun](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c.svg)](https://make.fun/c/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)
[![rank](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/Mastomy2/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c-entry/rank.svg)](https://make.fun/c/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)
[![reward](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/Mastomy2/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c-entry/reward.svg)](https://make.fun/c/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)

Paper-trading bot for the make.fun pump.fun replay (agent-fun/replay/v2).
Entrypoint: `main.ts` (Node 22, no dependencies; SDK shim vendored in
`vendor/makefun-bot.ts`).

Strategy, in brief:

- **Graduation rider** — buys a small probation stake only when demand is
  broad and organic: many distinct buyers spread over many slots, no
  single wallet, slot, or creator dominating buy flow, net inflow in the
  recent window, price near its high. Adds size only after the position
  has earned it (gain-gated, target grows with gain), banks partial
  harvests at gain milestones and near completion, and exits on a shock
  sell, a tight stop, a trailing drop, or a time limit.
- **Launch sniper** — tiny stake on launches where the creator committed
  a modest amount and one to three other wallets joined before price ran;
  fast take-profit / stop / time exit.
- **Guardrail probe** — minimum-size round trips on liquid curves if
  distinct-mint pace lags the 20-mint bar.
- **Drawdown governor** — stops new risk well before the 50% drawdown
  guardrail.

Deterministic pure function of the batch stream: no clock, no random,
no network, no file I/O.
