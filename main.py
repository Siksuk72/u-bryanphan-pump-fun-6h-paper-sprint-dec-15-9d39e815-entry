"""Velocity rotation bot for the pumpfun-replay/v2 paper sprint.

Wire protocol: the harness sends a hello line, then one batch per slot
group; this bot answers every batch with exactly one reply line holding
its orders for that slot. Everything is deterministic: no clock, no
randomness, and every candidate list is sorted before orders are cut.

Idea in one paragraph: the guardrail forces breadth (round trips on at
least 20 coins) while the harness allows only a handful of open
positions, so the bot must rotate. It buys small clips of coins whose
trade velocity and price are both rising, refuses coins that have
already pumped too far or whose creator is selling, and exits fast on
take-profit, a trailing give-back, a stop-loss, or a time stop. Size
is clipped by the per-order reserve cap, so early thin curves are
skipped until a meaningful clip fits under the cap.
"""

import json
import sys

LAMPORTS = 1_000_000_000

# --- sizing -------------------------------------------------------------
TARGET_CLIP = 90_000_000        # 0.09 SOL for a normal entry
STRONG_CLIP = 150_000_000       # 0.15 SOL for a top-scored entry
MIN_CLIP = 20_000_000           # never bother below 0.02 SOL
BREADTH_CLIP = 20_000_000       # late breadth-filling clip, kept tiny
BUY_SLIPPAGE_BPS = 1800
SELL_SLIPPAGE_BPS = 5000        # exits must land; price is secondary

# --- entry filters ------------------------------------------------------
MIN_REAL_RESERVE = 1_400_000_000   # 1.4 SOL real reserve => cap >= 0.014
MIN_AGE_SLOTS = 10
MAX_AGE_SLOTS = 6000               # roughly forty minutes of slots
MIN_RECENT_TRADES = 3
MIN_RECENT_BUYERS = 2
MIN_MOMENTUM = 0.02                # +4% over the lookback window
MAX_MOMENTUM = 1.60                # anti-chase: not already vertical
MAX_FROM_FIRST = 3.2               # anti-chase vs first seen price
MIN_BUY_SHARE = 0.50               # buy SOL share of recent flow
LOOKBACK_SLOTS = 420
FLOW_SLOTS = 520

# --- exits --------------------------------------------------------------
TAKE_PROFIT = 0.30
TRAIL_ARM = 0.15                   # trailing stop arms above +15%
TRAIL_GIVEBACK = 0.10              # sell after giving back 10% of peak
STOP_LOSS = -0.10
SOFT_TIME_STOP = 750               # slots; exit if not working by then
HARD_TIME_STOP = 1700              # slots; exit regardless
SOFT_TIME_MIN_GAIN = 0.05

# --- window shape (6h is about 54k slots) -------------------------------
BREADTH_DEADLINE = 6_000          # after this, loosen filters for breadth
BREADTH_URGENT = 20_000            # after this, take almost any liquid coin
NO_NEW_AFTER = 51_500              # stop opening; let exits finish flat
FLATTEN_AFTER = 53_200             # sell everything still held
NEEDED_COINS = 28                  # guardrail is 20; aim well past it


class Coin:
    """Per-mint rolling state built from the event stream."""

    __slots__ = (
        "mint", "creator", "created_slot", "first_price", "price",
        "real_quote", "virtual_quote", "virtual_token", "complete",
        "samples", "flow", "creator_sold", "last_trade_slot", "trades",
    )

    def __init__(self, mint, slot):
        self.mint = mint
        self.creator = None
        self.created_slot = None
        self.first_price = None
        self.price = None
        self.real_quote = 0
        self.virtual_quote = 0
        self.virtual_token = 0
        self.complete = False
        self.samples = []          # (slot, price), pruned to lookback
        self.flow = []             # (slot, is_buy, sol, user)
        self.creator_sold = False
        self.last_trade_slot = slot
        self.trades = 0

    def set_reserves(self, slot, v_quote, v_token, real_quote):
        self.virtual_quote = v_quote
        self.virtual_token = v_token
        self.real_quote = real_quote
        if v_token > 0 and v_quote > 0:
            self.price = v_quote / v_token
            if self.first_price is None:
                self.first_price = self.price
            if self.samples and self.samples[-1][0] == slot:
                self.samples[-1] = (slot, self.price)
            else:
                self.samples.append((slot, self.price))
        cutoff = slot - LOOKBACK_SLOTS - 200
        while self.samples and self.samples[0][0] < cutoff:
            self.samples.pop(0)
        flow_cutoff = slot - FLOW_SLOTS
        while self.flow and self.flow[0][0] < flow_cutoff:
            self.flow.pop(0)

    def momentum(self, slot):
        """Price change vs the oldest sample still inside the lookback."""
        if self.price is None or not self.samples:
            return None
        base = None
        for s_slot, s_price in self.samples:
            if s_slot <= slot - 60:      # need a little separation
                base = s_price
            else:
                break
        if base is None or base <= 0:
            return None
        return self.price / base - 1.0

    def flow_stats(self):
        buy_sol = 0
        sell_sol = 0
        buyers = set()
        for _slot, is_buy, sol, user in self.flow:
            if is_buy:
                buy_sol += sol
                buyers.add(user)
            else:
                sell_sol += sol
        total = buy_sol + sell_sol
        share = (buy_sol / total) if total > 0 else 0.0
        return len(self.flow), len(buyers), share, buy_sol


class Bot:
    def __init__(self, hello):
        self.hello = hello
        caps = hello["caps"]
        self.max_positions = caps["max_open_positions"]
        self.max_orders = caps["max_orders_per_batch"]
        self.order_bps = caps["max_order_bps_of_real_reserve"]
        fees = hello["fees"]
        self.tx_fee = int(fees["base_fee_lamports"]) + int(
            fees["priority_fee_lamports"])
        self.cash = int(hello["capital"]["lamports"])
        self.coins = {}
        self.positions = {}        # mint -> (token_amount, cost_lamports)
        self.pending = {}          # client_id -> order dict
        self.entry_slot = {}       # mint -> slot the buy was decided
        self.peak_gain = {}        # mint -> best gain seen while held
        self.attempted = set()     # mints ever bought or buy-attempted
        self.sold_coins = set()    # mints with a filled sell
        self.bought_coins = set()  # mints with a filled buy
        self.counter = 0
        self.first_slot = None
        self.slot = 0

    # -- bookkeeping ------------------------------------------------------
    def next_id(self):
        self.counter += 1
        return "v%d" % self.counter

    def coin(self, mint, slot):
        found = self.coins.get(mint)
        if found is None:
            found = Coin(mint, slot)
            self.coins[mint] = found
        return found

    def ingest(self, batch):
        self.slot = batch["slot"]
        if self.first_slot is None:
            self.first_slot = self.slot
        for fill in batch["fills"]:
            self.pending.pop(fill["client_id"], None)
            if fill["status"] == "filled":
                if fill["side"] == "buy":
                    self.bought_coins.add(fill["mint"])
                else:
                    self.sold_coins.add(fill["mint"])
        account = batch["account"]
        self.cash = int(account["cash_lamports"])
        self.positions = {}
        for pos in account["positions"]:
            tokens = int(pos["token_amount"])
            if tokens > 0:
                self.positions[pos["mint"]] = (
                    tokens, int(pos["cost_lamports"]))
        for mark in batch["marks"]:
            coin = self.coin(mark["mint"], mark["slot"])
            coin.set_reserves(
                mark["slot"],
                int(mark["virtual_quote_reserves"]),
                int(mark["virtual_token_reserves"]),
                int(mark["real_quote_reserves"]),
            )
        for event in batch["events"]:
            kind = event["event"]
            mint = event["mint"]
            coin = self.coin(mint, event["slot"])
            if kind == "CreateEvent":
                coin.creator = event["creator"]
                coin.created_slot = event["slot"]
                coin.set_reserves(
                    event["slot"],
                    int(event["virtual_quote_reserves"]),
                    int(event["virtual_token_reserves"]),
                    0,
                )
            elif kind == "TradeEvent":
                coin.trades += 1
                coin.last_trade_slot = event["slot"]
                if coin.creator is None:
                    coin.creator = event["creator"]
                sol = int(event["sol_amount"])
                coin.flow.append(
                    (event["slot"], bool(event["is_buy"]), sol,
                     event["user"]))
                if not event["is_buy"] and event["user"] == coin.creator:
                    coin.creator_sold = True
                coin.set_reserves(
                    event["slot"],
                    int(event["virtual_quote_reserves"]),
                    int(event["virtual_token_reserves"]),
                    int(event["real_quote_reserves"]),
                )
            else:  # CompleteEvent
                coin.complete = True

    def pending_mints(self, side):
        return {o["mint"] for o in self.pending.values()
                if o["side"] == side}

    def free_cash(self):
        free = self.cash
        for order in self.pending.values():
            free -= self.tx_fee
            if order["side"] == "buy":
                free -= order["quote_lamports"]
        return free

    def round_trips(self):
        return len(self.bought_coins & self.sold_coins)

    # -- exits ------------------------------------------------------------
    def gain_of(self, mint):
        """Approximate open gain: mark value of the holding over cost."""
        tokens, cost = self.positions[mint]
        coin = self.coins.get(mint)
        if coin is None or coin.price is None or cost <= 0:
            return None
        # A curve sell realises a little under the marginal price; the
        # 0.97 factor keeps exit triggers honest about that drag.
        value = tokens * coin.price * 0.97
        return value / cost - 1.0

    def exit_orders(self, elapsed):
        orders = []
        selling = self.pending_mints("sell")
        for mint in sorted(self.positions):
            if mint in selling:
                continue
            coin = self.coins.get(mint)
            gain = self.gain_of(mint)
            held_for = self.slot - self.entry_slot.get(mint, self.slot)
            reason = False
            if elapsed >= FLATTEN_AFTER:
                reason = True
            elif coin is not None and coin.creator_sold:
                reason = True
            elif gain is not None:
                peak = max(self.peak_gain.get(mint, gain), gain)
                self.peak_gain[mint] = peak
                if gain >= TAKE_PROFIT:
                    reason = True
                elif gain <= STOP_LOSS:
                    reason = True
                elif peak >= TRAIL_ARM and gain <= peak - TRAIL_GIVEBACK:
                    reason = True
                elif held_for >= HARD_TIME_STOP:
                    reason = True
                elif (held_for >= SOFT_TIME_STOP
                      and gain < SOFT_TIME_MIN_GAIN):
                    reason = True
            elif held_for >= HARD_TIME_STOP:
                reason = True
            if reason:
                tokens, _cost = self.positions[mint]
                orders.append({
                    "side": "sell",
                    "client_id": self.next_id(),
                    "mint": mint,
                    "token_amount": str(tokens),
                    "max_slippage_bps": SELL_SLIPPAGE_BPS,
                })
        return orders

    # -- entries ----------------------------------------------------------
    def candidate_score(self, coin, elapsed, breadth_pressure):
        """Return (score, clip) for a buyable coin, else None."""
        if coin.complete or coin.creator_sold:
            return None
        if coin.mint in self.attempted or coin.mint in self.positions:
            return None
        if coin.price is None or coin.first_price is None:
            return None
        cap = coin.real_quote * self.order_bps // 10_000
        if cap < MIN_CLIP:
            return None
        age = None
        if coin.created_slot is not None:
            age = self.slot - coin.created_slot
            if age < MIN_AGE_SLOTS or age > MAX_AGE_SLOTS:
                if not breadth_pressure:
                    return None
                if age < MIN_AGE_SLOTS:
                    return None
        if coin.real_quote < MIN_REAL_RESERVE and not breadth_pressure:
            return None
        if coin.price / coin.first_price > MAX_FROM_FIRST:
            return None
        trades, buyers, share, buy_sol = coin.flow_stats()
        momentum = coin.momentum(self.slot)
        if momentum is None:
            return None
        if breadth_pressure and elapsed >= BREADTH_URGENT:
            # Breadth is about to be missed: any liquid, not-dumping
            # coin with some buying will do, at a small clip.
            if trades < 2 or share < 0.40 or momentum < -0.15:
                return None
            if momentum > MAX_MOMENTUM:
                return None
            return (momentum, min(BREADTH_CLIP, cap))
        if breadth_pressure:
            if trades < 4 or buyers < 3 or share < 0.55:
                return None
            if momentum < 0.02 or momentum > MAX_MOMENTUM:
                return None
            return (momentum + share * 0.2, min(TARGET_CLIP, cap))
        if trades < MIN_RECENT_TRADES or buyers < MIN_RECENT_BUYERS:
            return None
        if share < MIN_BUY_SHARE:
            return None
        if momentum < MIN_MOMENTUM or momentum > MAX_MOMENTUM:
            return None
        # Score blends momentum, flow dominance, velocity and depth.
        velocity = min(trades, 40) / 40.0
        depth = min(coin.real_quote / (12 * LAMPORTS), 1.0)
        flow = min(buy_sol / (6 * LAMPORTS), 1.0)
        score = (min(momentum, 0.9) * 2.0 + share + velocity * 0.6
                 + depth * 0.5 + flow * 0.5)
        clip = STRONG_CLIP if score >= 2.4 else TARGET_CLIP
        return (score, min(clip, cap))

    def entry_orders(self, elapsed, room):
        if room <= 0 or elapsed >= NO_NEW_AFTER:
            return []
        done = self.round_trips()
        in_flight = len(self.positions) + len(self.pending_mints("buy"))
        breadth_pressure = (
            elapsed >= BREADTH_DEADLINE
            and done + in_flight < NEEDED_COINS)
        scored = []
        for mint in sorted(self.coins):
            coin = self.coins[mint]
            verdict = self.candidate_score(coin, elapsed, breadth_pressure)
            if verdict is not None:
                scored.append((-verdict[0], mint, verdict[1]))
        scored.sort()
        orders = []
        free = self.free_cash()
        for _neg_score, mint, clip in scored:
            if len(orders) >= room:
                break
            if clip < MIN_CLIP or free < clip + self.tx_fee:
                continue
            orders.append({
                "side": "buy",
                "client_id": self.next_id(),
                "mint": mint,
                "quote_lamports": clip,
                "max_slippage_bps": BUY_SLIPPAGE_BPS,
            })
            self.attempted.add(mint)
            self.entry_slot[mint] = self.slot
            free -= clip + self.tx_fee
        return orders

    # -- one batch --------------------------------------------------------
    def decide(self, batch):
        self.ingest(batch)
        elapsed = self.slot - (self.first_slot or self.slot)
        orders = self.exit_orders(elapsed)
        committed = len(self.positions) + len(self.pending_mints("buy"))
        room = self.max_positions - committed
        orders.extend(self.entry_orders(elapsed, room))
        orders = orders[: self.max_orders]
        for order in orders:
            stored = dict(order)
            if stored["side"] == "buy":
                stored["quote_lamports"] = int(stored["quote_lamports"])
            self.pending[stored["client_id"]] = stored
        wire = []
        for order in orders:
            item = dict(order)
            if item["side"] == "buy":
                item["quote_lamports"] = str(item["quote_lamports"])
            wire.append(item)
        return wire

    def prune(self):
        """Drop stale non-held coins so a 6h stream stays light."""
        if len(self.coins) < 4000:
            return
        keep = set(self.positions) | self.pending_mints("buy")
        stale = [m for m, c in self.coins.items()
                 if m not in keep
                 and self.slot - c.last_trade_slot > 6000]
        for mint in stale:
            del self.coins[mint]


def main():
    bot = None
    out = sys.stdout
    for line in sys.stdin:
        line = line.strip()
        if not line:
            continue
        message = json.loads(line)
        kind = message.get("type")
        if kind == "hello":
            bot = Bot(message)
        elif kind == "batch":
            orders = bot.decide(message) if bot is not None else []
            if bot is not None:
                bot.prune()
            reply = {"type": "reply", "seq": message["seq"],
                     "orders": orders}
            out.write(json.dumps(reply, separators=(",", ":")) + "\n")
            out.flush()
        elif kind == "done":
            break


if __name__ == "__main__":
    main()
