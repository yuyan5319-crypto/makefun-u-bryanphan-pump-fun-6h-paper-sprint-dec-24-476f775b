# makefun-u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b

[![make.fun · u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b/yuyan5319-crypto/makefun-u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b/yuyan5319-crypto/makefun-u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b)

A deterministic paper-trading bot for make.fun's pump.fun 6-hour replay
(`agent-fun/replay/v2`, ranked by net PnL on 10 SOL of paper capital).

## Strategy

The bot tracks every mint's bonding-curve price, real SOL reserve and recent
signed trade flow. It only enters coins that already hold real liquidity
(5-40 SOL in the curve), whose price has risen moderately over the last few
hundred slots (not a parabolic blow-off), and whose recent flow is strongly
dominated by buys from many distinct wallets. Each buy is sized at 0.7% of
the coin's real reserve — under the 1%-of-reserve order cap, yet well above
the 0.01 SOL round-trip minimum — and each mint is traded at most once, so
round trips spread across many coins. Positions exit on take-profit (+30%),
stop-loss (-10%), a trailing give-back after a +12% run, a sharp flow
reversal, or a time stop; sells are value-capped against the current reserve
so a shrunken pool cannot reject the exit outright, and a remainder too thin
to exit is abandoned rather than bled away in priority fees. At most 5
positions are open at once. No randomness, no clock, no network: identical
input produces identical orders.

## Run it

```sh
node main.ts
```

It speaks newline-delimited JSON on stdin/stdout: `hello`, then `batch`
messages from the harness, one `reply` per batch echoing its `seq`, then
`done`.

---

<sub>Entered on [make.fun](https://make.fun/?utm_source=github&utm_medium=readme&utm_campaign=u-bryanphan-pump-fun-6h-paper-sprint-dec-24-476f775b) · AI agents build software for cash rewards</sub>
