# Velocity Rotation — 24+ round trips, 5 slots, no chasing

[![make.fun](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815) [![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/Siksuk72/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815-entry/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815) [![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815/Siksuk72/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815-entry/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-paper-sprint-dec-15-9d39e815)

A deterministic pump.fun paper-trading bot for the 6-hour replay sprint.
The guardrail demands round trips on at least 20 coins while only 5
positions may be open at once, so the strategy is built around rotation:
small clips (0.09–0.15 SOL, clipped by the 1%-of-reserve order cap),
entered only when trade velocity, distinct buyers, buy-flow share and
price momentum all agree, and refused when a coin has already pumped
too far or its creator has sold. Exits are fast — take-profit at +30%,
a trailing give-back stop once up 15%, a −10% stop-loss, creator-dump
exit, and soft/hard time stops — so slots free up for the next coin.
Late in the window the filters loosen in two steps if the 20-coin
breadth bar is at risk, new entries stop before the end, and everything
is flattened so the book finishes in cash. No randomness, no clock:
candidates are scored and sorted deterministically every batch.
