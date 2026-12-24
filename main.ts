// Pump.fun 6H paper sprint bot — deterministic momentum / flow follower.
//
// Protocol: agent-fun/replay/v2 NDJSON. The harness sends hello, then batch
// messages (chain events, marks, fills, account) and finally done. We answer
// every batch with exactly one reply echoing its seq, carrying our orders.
//
// Strategy sketch:
//  - Track every mint's bonding-curve price (virtual quote / virtual token),
//    real SOL reserve, trade count and recent signed trade flow.
//  - Enter only coins that already hold real liquidity, whose price has been
//    rising at a moderate (not parabolic) pace, and whose recent flow is
//    dominated by buys from several distinct wallets.
//  - Size each buy as a small fraction of the coin's real reserve so the
//    order stays well under the 100 bps-of-reserve cap, yet comfortably
//    above the 0.01 SOL round-trip minimum.
//  - Exit on take-profit, stop-loss, a trailing give-back after a good run,
//    a flow reversal, or a time stop — whichever comes first.
//  - Trade each mint at most once, so round trips spread across many coins
//    (the guardrail wants >= 20 distinct mints) instead of churning one.
// No randomness, no clock, no network: identical input, identical orders.

type Order =
  | { side: "buy"; client_id: string; mint: string; quote_lamports: string; max_slippage_bps: number }
  | { side: "sell"; client_id: string; mint: string; token_amount: string; max_slippage_bps: number };

interface FlowTick { slot: number; signedSol: number; user: string; isBuy: boolean }
interface PriceTick { slot: number; price: number }

interface MintState {
  mint: string;
  firstSlot: number;
  lastSlot: number;
  trades: number;
  price: number;          // lamports per token unit, scaled by 1e6 for precision
  realSol: number;        // lamports
  virtualSol: number;
  complete: boolean;
  flow: FlowTick[];       // recent trades, pruned to FLOW_WINDOW slots
  prices: PriceTick[];    // sparse price snapshots
  lastSnapSlot: number;
}

interface PositionState {
  mint: string;
  entrySlot: number;
  entryPrice: number;     // scaled like MintState.price
  peakPrice: number;
  sellAttempts: number;
  sellFraction: number;   // fraction of the holding the next sell order tries
  nextSellSlot: number;   // cooldown gate so a stuck exit cannot spam orders
  sellOrders: number;     // total sell orders issued for this position
}

const LAMPORTS = 1_000_000_000;

// Entry filters. Dev grading of the first version (102 coins, 22% win rate)
// showed loose entries mostly bought local tops and paid ~2.5% round-trip
// curve fees for the privilege, so the bar is set higher here: deeper pools,
// stronger net inflow, more distinct buyers, a firmer (but not parabolic)
// rise. Fewer, better trades also dilute the fixed priority fee per order.
const MIN_REAL_SOL = 5 * LAMPORTS;      // some real money already in the curve
const MAX_REAL_SOL = 40 * LAMPORTS;     // early/mid curve, not late-stage
const MIN_TRADES = 10;
const FLOW_WINDOW = 220;                // slots of flow we judge (~90 seconds)
const MIN_NET_FLOW = 1.3 * LAMPORTS;    // net buy flow inside the window
const MIN_BUY_SHARE = 0.82;             // buys / (buys + sells) by volume
const MIN_BUYERS = 7;                   // distinct buying wallets in window
const MIN_RISE = 0.07;                  // price rise over the lookback
const MAX_RISE = 0.30;                  // early curves move fast; cap the chase
const LOOKBACK = 320;                   // slots for the rise measurement

// Sizing.
const SIZE_BPS_OF_RESERVE = 70;         // 0.70% of real reserve (cap is 1%)
const MIN_BUY = 0.035 * LAMPORTS;
const MAX_BUY = 0.20 * LAMPORTS;

// Exits. The first version's worst coin lost almost its whole stake: the
// stop-loss fired, but a full-holding sell exceeded the 1%-of-reserve order
// cap once the pool had shrunk, so the sell was rejected batch after batch
// while the price collapsed. Sells are now value-capped against the current
// reserve (see below), the stop is tighter, and winners get more room.
const TAKE_PROFIT = 0.30;
const STOP_LOSS = -0.10;
const TRAIL_ARM = 0.12;                 // trailing stop arms after +12%
const TRAIL_GIVEBACK = 0.08;            // sell if 8% below the peak
const TIME_STOP = 450;                  // slots (~3 minutes)
const NO_PROGRESS_SLOTS = 160;          // exit a flat position this old
const SELL_CAP_BPS = 85;                // sell value cap vs current reserve
const SELL_COOLDOWN = 40;               // slots between sell attempts
const DUST_VALUE = 0.004 * LAMPORTS;    // below this, stop paying fees to exit
const MAX_OPEN = 5;
const MAX_ORDERS = 16;

const mints = new Map<string, MintState>();
const positions = new Map<string, PositionState>();
const pendingBuy = new Set<string>();   // mints with a buy order in flight
const pendingSell = new Set<string>();  // mints with a sell order in flight
const traded = new Set<string>();       // mints already entered once
const buyCooldown = new Map<string, number>(); // mint -> slot before retrying a rejected buy
const MAX_SELL_ORDERS = 6;              // then abandon the remainder as dust
let orderCounter = 0;
let cashLamports = 10 * LAMPORTS;

function num(v: unknown): number {
  const n = typeof v === "string" ? Number(v) : typeof v === "number" ? v : 0;
  return Number.isFinite(n) ? n : 0;
}

function priceOf(virtualSol: number, virtualToken: number): number {
  if (virtualSol <= 0 || virtualToken <= 0) return 0;
  return (virtualSol / virtualToken) * 1e6;
}

function stateFor(mint: string, slot: number): MintState {
  let s = mints.get(mint);
  if (!s) {
    s = {
      mint, firstSlot: slot, lastSlot: slot, trades: 0, price: 0,
      realSol: 0, virtualSol: 0, complete: false,
      flow: [], prices: [], lastSnapSlot: -1e9,
    };
    mints.set(mint, s);
  }
  return s;
}

function snapshot(s: MintState, slot: number): void {
  if (s.price <= 0) return;
  if (slot - s.lastSnapSlot >= 20) {
    s.prices.push({ slot, price: s.price });
    s.lastSnapSlot = slot;
    while (s.prices.length > 0 && slot - s.prices[0].slot > LOOKBACK + 200) s.prices.shift();
  }
}

function pruneFlow(s: MintState, slot: number): void {
  let drop = 0;
  while (drop < s.flow.length && slot - s.flow[drop].slot > FLOW_WINDOW) drop++;
  if (drop > 0) s.flow.splice(0, drop);
}

function applyEvent(ev: any, batchSlot: number): string | null {
  if (!ev || typeof ev.mint !== "string") return null;
  const slot = typeof ev.slot === "number" ? ev.slot : batchSlot;
  const s = stateFor(ev.mint, slot);
  s.lastSlot = slot;
  if (ev.event === "CreateEvent") {
    s.virtualSol = num(ev.virtual_sol_reserves);
    s.price = priceOf(s.virtualSol, num(ev.virtual_token_reserves));
    snapshot(s, slot);
    return ev.mint;
  }
  if (ev.event === "CompleteEvent") {
    s.complete = true;
    return ev.mint;
  }
  if (ev.event !== "TradeEvent") return null;
  s.trades++;
  s.virtualSol = num(ev.virtual_sol_reserves);
  s.realSol = num(ev.real_sol_reserves);
  const p = priceOf(s.virtualSol, num(ev.virtual_token_reserves));
  if (p > 0) s.price = p;
  const sol = num(ev.sol_amount);
  s.flow.push({ slot, signedSol: ev.is_buy ? sol : -sol, user: String(ev.user ?? ""), isBuy: !!ev.is_buy });
  pruneFlow(s, slot);
  snapshot(s, slot);
  return ev.mint;
}

function riseOverLookback(s: MintState, slot: number): number | null {
  // Oldest snapshot at or before slot-LOOKBACK/2, preferring one near LOOKBACK ago.
  let best: PriceTick | null = null;
  for (const t of s.prices) {
    if (t.slot <= slot - 60) best = t;
    if (t.slot <= slot - LOOKBACK) { best = t; break; }
  }
  if (!best || best.price <= 0 || s.price <= 0) return null;
  return s.price / best.price - 1;
}

interface Candidate { mint: string; score: number; size: number }

function evaluate(s: MintState, slot: number): Candidate | null {
  if (s.complete || s.price <= 0) return null;
  if (s.realSol < MIN_REAL_SOL || s.realSol > MAX_REAL_SOL) return null;
  if (s.trades < MIN_TRADES) return null;
  if (traded.has(s.mint) || positions.has(s.mint) || pendingBuy.has(s.mint)) return null;
  if (slot < (buyCooldown.get(s.mint) ?? 0)) return null;

  pruneFlow(s, slot);
  let buyVol = 0, sellVol = 0;
  const buyers = new Set<string>();
  for (const t of s.flow) {
    if (t.isBuy) { buyVol += t.signedSol; if (t.user) buyers.add(t.user); }
    else sellVol += -t.signedSol;
  }
  const net = buyVol - sellVol;
  const total = buyVol + sellVol;
  if (total <= 0 || net < MIN_NET_FLOW) return null;
  if (buyVol / total < MIN_BUY_SHARE) return null;
  if (buyers.size < MIN_BUYERS) return null;

  const rise = riseOverLookback(s, slot);
  if (rise === null || rise < MIN_RISE || rise > MAX_RISE) return null;

  let size = Math.floor((s.realSol * SIZE_BPS_OF_RESERVE) / 10000);
  size = Math.min(size, MAX_BUY);
  if (size < MIN_BUY) return null;
  if (size > cashLamports * 0.25) return null;

  // Prefer strong net flow relative to the pool, moderate rise, more buyers.
  const score = (net / s.realSol) * 2 + Math.min(rise, 0.3) + buyers.size * 0.01;
  return { mint: s.mint, score, size };
}

function handleFills(fills: any[], slot: number): void {
  for (const f of fills) {
    if (!f || typeof f.mint !== "string") continue;
    const mint = f.mint as string;
    if (f.side === "buy") {
      pendingBuy.delete(mint);
      if (f.status === "filled") {
        const quote = num(f.quote_lamports);
        const tokens = num(f.token_amount);
        const s = mints.get(mint);
        const entryPrice = tokens > 0 && quote > 0 ? (quote / tokens) * 1e6 : (s ? s.price : 0);
        positions.set(mint, {
          mint,
          entrySlot: typeof f.slot === "number" ? f.slot : slot,
          entryPrice,
          peakPrice: Math.max(entryPrice, s ? s.price : 0),
          sellAttempts: 0,
          sellFraction: 1,
          nextSellSlot: 0,
          sellOrders: 0,
        });
      } else {
        // A rejected/failed buy frees the mint for a later retry, but not
        // immediately: retrying every batch just piles up rejections.
        traded.delete(mint);
        buyCooldown.set(mint, slot + 500);
      }
    } else if (f.side === "sell") {
      pendingSell.delete(mint);
      const pos = positions.get(mint);
      if (f.status !== "filled" && pos) {
        // Retry smaller and later: the holding may exceed the order-size
        // cap against a shrunken pool, and hammering every batch only
        // piles up rejected orders.
        pos.sellAttempts++;
        pos.sellFraction = Math.max(0.05, pos.sellFraction * 0.5);
        pos.nextSellSlot = slot + SELL_COOLDOWN * 2;
      } else if (pos) {
        // A filled sell that leaves a remainder filled only in part;
        // wait before paying another priority fee for the next slice.
        pos.nextSellSlot = slot + 60;
      }
    }
  }
}

function decide(batch: any): Order[] {
  const slot: number = typeof batch.slot === "number" ? batch.slot : 0;
  const orders: Order[] = [];

  if (batch.account && typeof batch.account.cash_lamports === "string") {
    cashLamports = num(batch.account.cash_lamports);
  }
  const holdings = new Map<string, bigint>();
  const costs = new Map<string, number>();
  if (batch.account && Array.isArray(batch.account.positions)) {
    for (const p of batch.account.positions) {
      if (p && typeof p.mint === "string") {
        try { holdings.set(p.mint, BigInt(p.token_amount)); } catch { /* ignore */ }
        costs.set(p.mint, num(p.cost_lamports));
      }
    }
  }
  // Drop local position records the account no longer shows (fully sold).
  for (const mint of [...positions.keys()]) {
    if (!holdings.has(mint) && !pendingSell.has(mint)) positions.delete(mint);
  }

  const touched = new Set<string>();
  if (Array.isArray(batch.events)) {
    for (const ev of batch.events) {
      const m = applyEvent(ev, slot);
      if (m) touched.add(m);
    }
  }
  if (Array.isArray(batch.marks)) {
    for (const mk of batch.marks) {
      if (!mk || typeof mk.mint !== "string") continue;
      const s = stateFor(mk.mint, slot);
      s.realSol = num(mk.real_quote_reserves);
      s.virtualSol = num(mk.virtual_quote_reserves);
      const p = priceOf(s.virtualSol, num(mk.virtual_token_reserves));
      if (p > 0) s.price = p;
      s.lastSlot = slot;
      snapshot(s, slot);
      touched.add(mk.mint);
    }
  }
  if (Array.isArray(batch.fills)) handleFills(batch.fills, slot);

  // ---- exits first: freeing a slot matters more than a new entry ----
  for (const pos of positions.values()) {
    if (orders.length >= MAX_ORDERS) break;
    const held = holdings.get(pos.mint);
    if (!held || held <= 0n || pendingSell.has(pos.mint)) continue;
    const s = mints.get(pos.mint);
    if (!s || s.price <= 0 || pos.entryPrice <= 0) continue;
    if (s.price > pos.peakPrice) pos.peakPrice = s.price;
    const gain = s.price / pos.entryPrice - 1;
    const peakGain = pos.peakPrice / pos.entryPrice - 1;
    const heldSlots = slot - pos.entrySlot;

    pruneFlow(s, slot);
    let recentNet = 0;
    for (const t of s.flow) if (slot - t.slot <= 90) recentNet += t.signedSol;

    const exit =
      s.complete ||
      gain >= TAKE_PROFIT ||
      gain <= STOP_LOSS ||
      (peakGain >= TRAIL_ARM && s.price <= pos.peakPrice * (1 - TRAIL_GIVEBACK)) ||
      heldSlots >= TIME_STOP ||
      (heldSlots >= NO_PROGRESS_SLOTS && gain < 0.01) ||
      (heldSlots >= 120 && gain < 0.02 && recentNet < -0.35 * LAMPORTS);
    if (!exit) continue;
    if (slot < pos.nextSellSlot) continue;
    if (pos.sellOrders >= MAX_SELL_ORDERS) {
      // The pool is too thin to exit the remainder; each further slice
      // costs a priority fee worth more than it recovers. Abandon it
      // (the harness flattens/writes off what is left at the end) and
      // free the local slot for a fresh coin.
      positions.delete(pos.mint);
      continue;
    }

    // Cap the sell's value against the pool as it is NOW: the order-size
    // cap is 1% of the current real reserve, so after a dump a
    // full-holding sell is rejected outright. Sell in slices that fit.
    const heldValue = (Number(held) * s.price) / 1e6; // lamports, approx
    if (heldValue > 0 && heldValue < DUST_VALUE && pos.sellOrders >= 2) {
      positions.delete(pos.mint);
      continue;
    }
    let fraction = pos.sellFraction;
    if (heldValue > 0 && s.realSol > 0) {
      const capValue = (s.realSol * SELL_CAP_BPS) / 10000;
      fraction = Math.min(fraction, capValue / heldValue);
    }
    let amount = held;
    if (fraction < 1) {
      amount = (held * BigInt(Math.max(1, Math.round(fraction * 10000)))) / 10000n;
      if (amount <= 0n) amount = 1n;
      if (amount > held) amount = held;
    }
    pos.nextSellSlot = slot + SELL_COOLDOWN;
    pos.sellOrders++;
    orders.push({
      side: "sell",
      client_id: `s${++orderCounter}`,
      mint: pos.mint,
      token_amount: amount.toString(),
      max_slippage_bps: 2000,
    });
    pendingSell.add(pos.mint);
  }

  // ---- entries ----
  const openCount = positions.size + pendingBuy.size;
  let room = Math.min(MAX_OPEN - openCount, MAX_ORDERS - orders.length);
  if (room > 0 && cashLamports > LAMPORTS) {
    const candidates: Candidate[] = [];
    for (const mint of touched) {
      const s = mints.get(mint);
      if (!s) continue;
      const c = evaluate(s, slot);
      if (c) candidates.push(c);
    }
    candidates.sort((a, b) => (b.score - a.score) || (a.mint < b.mint ? -1 : 1));
    for (const c of candidates) {
      if (room <= 0) break;
      orders.push({
        side: "buy",
        client_id: `b${++orderCounter}`,
        mint: c.mint,
        quote_lamports: String(c.size),
        max_slippage_bps: 450,
      });
      pendingBuy.add(c.mint);
      traded.add(c.mint);
      room--;
    }
  }

  return orders;
}

let buffer = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk: string) => {
  buffer += chunk;
  let idx: number;
  while ((idx = buffer.indexOf("\n")) >= 0) {
    const line = buffer.slice(0, idx).trim();
    buffer = buffer.slice(idx + 1);
    if (!line) continue;
    let msg: any;
    try { msg = JSON.parse(line); } catch { continue; }
    if (msg.type === "hello") {
      if (msg.capital && typeof msg.capital.lamports === "string") {
        cashLamports = num(msg.capital.lamports);
      }
    } else if (msg.type === "batch") {
      let orders: Order[] = [];
      try { orders = decide(msg); } catch { orders = []; }
      process.stdout.write(JSON.stringify({ type: "reply", seq: msg.seq, orders }) + "\n");
    } else if (msg.type === "done") {
      // Nothing to answer; the harness closes the run.
    }
  }
});
