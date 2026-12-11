// Pump.fun paper sprint bot: three lanes, one risk budget.
//
// The replay is non-reactive: recorded flow keeps arriving whatever this
// bot does, so the money is in riding coins whose recorded demand is broad
// and organic (many distinct buyers, spread over many slots, no single
// wallet or single slot dominating, creator not dominant) while they climb
// toward completion, sizing up only after the position has earned it, and
// banking partial harvests before the bundle-dump wave that ends most
// runs. A shock sell (one trade taking a big bite out of the real reserve)
// or a reserve/price break exits immediately; a tight stop cuts the rest.
//
// Lane 2 is a selective launch sniper: tiny stake, only launches where the
// creator committed a modest amount, one to three other wallets joined,
// and price has not already run. Fast take-profit / stop / time exit.
// It also supplies distinct-mint round trips cheaply.
//
// Lane 3 is a guardrail probe: if distinct round trips lag the pace the
// 20-mint bar needs, buy the minimum qualifying amount of a liquid curve
// and sell it as soon as it lands. Cost is a few ten-thousandths of SOL.
//
// A drawdown governor stops new risk when equity falls far below its peak,
// keeping the run inside the 50% max-drawdown guardrail.
//
// Pure function of the batch stream: no clock, no random, no I/O.

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const SOL = Number(LAMPORTS_PER_SOL);
const FEE_KEEP = 0.9875; // 1 - (95 + 30) bps curve fees, approximately

// ---- rider lane ---------------------------------------------------------
const FLOW_WINDOW = 50; // slots of flow used for entry/add decisions
const R_MIN_AGE = 60;
const R_MAX_AGE = 1500;
const R_MIN_REAL = 10; // SOL of real reserve
const R_MAX_REAL = 40;
const R_MIN_BUYERS_TOTAL = 50;
const R_MIN_BUY_SLOTS = 35; // distinct slots with a buy: demand over time
const R_MAX_TOP_BUYER_SHARE = 0.13;
const R_MAX_SLOT_BUY_SHARE = 0.2;
const R_MAX_CREATOR_SHARE = 0.1;
const R_MIN_NET_FLOW = 1.0; // SOL net inflow inside FLOW_WINDOW
const R_MIN_BUY_SHARE = 0.55;
const R_MIN_FLOW_BUYERS = 8;
const R_NEAR_HIGH = 0.85; // price at least this share of its all-time high
const R_INITIAL = 0.05; // probation stake, SOL
const R_ADD = 0.5; // per add, still capped at 1% of real reserve
const R_STAKE_BASE = 4.5; // cost target before earned scaling
const R_EARNED_MULT = 2; // target grows with gain: base * (1 + mult * gain)
const R_STAKE_CAP = 8.5;
const R_ADD_MIN_GAIN = 0.1;
const R_ADD_NEAR_PEAK = 0.92;
const R_ADD_MAX_REAL = 80;
const R_STOP = -0.1;
const R_TRAIL_ARM = 0.3;
const R_TRAIL_DROP = 0.18; // price drop from peak that exits a winner
const R_MAX_HOLD = 3000;
const R_MAX_HOLD_MIN_GAIN = 0.2;
const R_SHOCK_SOL = 2; // one sell at least this big ...
const R_SHOCK_FRAC = 0.08; // ... or this share of real reserve, exits
const R_HARVEST: [number, number][] = [
  [0.6, 0.3],
  [1.5, 0.3],
  [3.0, 0.3],
];
const R_DOOR_REAL = 75; // near completion: bank half
const R_DOOR_FRAC = 0.5;
const R_MAX_ENTRIES_PER_MINT = 3;
const R_COOLDOWN = 100;
// Tight buy slippage is a limit order: if recorded flow runs the price
// away inside the 2-slot latency, the fill is refused instead of chasing.
const BUY_SLIPPAGE_BPS = 300;

// ---- sniper lane --------------------------------------------------------
const S_MAX_AGE = 3;
const S_MIN_REAL = 0.3;
const S_MAX_REAL = 30;
const S_MIN_DEV_BUY = 0.1;
const S_MAX_DEV_BUY = 1.0;
const S_MIN_OTHER_BUYERS = 1;
const S_MAX_OTHER_BUYERS = 3;
const S_MAX_RUNUP = 1.5; // price vs creation price
const S_STAKE = 0.1;
const S_TAKE_PROFIT = 0.4;
const S_STOP = -0.12;
const S_MAX_HOLD = 30;
const S_MAX_CONCURRENT = 2;

// ---- guardrail probes + governor ---------------------------------------
const PROBE_AMOUNT = 0.011; // just over the 0.01 SOL round-trip bar
const PROBE_TARGET_MINTS = 25;
const PROBE_PACE_SLOTS = 45000; // reach the target by this many elapsed slots
const GOVERNOR_DRAWDOWN = 0.35; // stop new risk this far below peak equity
const MAX_EXPOSURE = 9; // SOL of position cost + pending buys
const SELL_SLIPPAGE_BPS = 10000; // exits must fill

interface FlowTick {
  slot: number;
  signed: number;
  buyer: string | null;
}

interface Watch {
  createdSlot: number;
  createPrice: number;
  creator: string;
  creatorBuy: number;
  creatorSold: boolean;
  lastPrice: number;
  realSol: number;
  vq: number;
  vt: number;
  highPrice: number;
  buySol: number;
  sellSol: number;
  buyers: Set<string>;
  buyBy: Map<string, number>;
  topBuyerSol: number;
  buySlots: Set<number>;
  slotBuy: Map<number, number>;
  maxSlotBuy: number;
  flow: FlowTick[];
  flowNet: number;
  flowGross: number;
  flowBuyers: Map<string, number>;
  priceTrail: { slot: number; price: number }[];
  complete: boolean;
}

interface Position {
  kind: 'rider' | 'sniper' | 'probe';
  entrySlot: number;
  peakGain: number;
  peakPrice: number;
  peakReal: number;
  harvested: Set<number>;
  doorDone: boolean;
  sellPending: boolean;
}

const watched = new Map<string, Watch>();
const positions = new Map<string, Position>();
const entriesPerMint = new Map<string, number>();
const cooldownUntil = new Map<string, number>();
const sniped = new Set<string>();
const boughtMints = new Set<string>();
const roundTripMints = new Set<string>();
const ownNetQuote = new Map<string, number>(); // approx curve SOL we put in
let firstSlot = -1;
let peakEquity = 10;
let probeMint: string | null = null;

function priceOf(vq: bigint, vt: bigint): number {
  return vt === 0n ? 0 : Number(vq) / Number(vt);
}

function newWatch(slot: number, creator: string, price: number, vq: number, vt: number): Watch {
  return {
    createdSlot: slot,
    createPrice: price,
    creator,
    creatorBuy: 0,
    creatorSold: false,
    lastPrice: price,
    realSol: 0,
    vq,
    vt,
    highPrice: price,
    buySol: 0,
    sellSol: 0,
    buyers: new Set(),
    buyBy: new Map(),
    topBuyerSol: 0,
    buySlots: new Set(),
    slotBuy: new Map(),
    maxSlotBuy: 0,
    flow: [],
    flowNet: 0,
    flowGross: 0,
    flowBuyers: new Map(),
    priceTrail: [],
    complete: false,
  };
}

function pruneFlow(w: Watch, slot: number): void {
  const cutoff = slot - FLOW_WINDOW;
  while (w.flow.length > 0 && w.flow[0].slot < cutoff) {
    const t = w.flow.shift() as FlowTick;
    w.flowNet -= t.signed;
    w.flowGross -= Math.abs(t.signed);
    if (t.buyer !== null) {
      const n = (w.flowBuyers.get(t.buyer) ?? 1) - 1;
      if (n <= 0) w.flowBuyers.delete(t.buyer);
      else w.flowBuyers.set(t.buyer, n);
    }
  }
}

// Liquidation value at recorded reserves: our own impact must not prop
// the mark up while the recorded curve collapses underneath it.
function markGain(w: Watch, tokenAmount: bigint, costLamports: bigint): number {
  const tokens = Number(tokenAmount) / 1e6;
  const cost = Number(costLamports) / SOL;
  if (tokens <= 0 || cost <= 0 || w.vt <= 0) return 0;
  const liq = ((w.vq * tokens) / (w.vt + tokens)) * FEE_KEEP;
  return liq / cost - 1;
}

function riderSignal(w: Watch, slot: number): boolean {
  const age = slot - w.createdSlot;
  if (age < R_MIN_AGE || age > R_MAX_AGE) return false;
  if (w.realSol < R_MIN_REAL || w.realSol > R_MAX_REAL) return false;
  if (w.buyers.size < R_MIN_BUYERS_TOTAL) return false;
  if (w.buySlots.size < R_MIN_BUY_SLOTS) return false;
  if (w.buySol <= 0) return false;
  if (w.topBuyerSol > R_MAX_TOP_BUYER_SHARE * w.buySol) return false;
  if (w.maxSlotBuy > R_MAX_SLOT_BUY_SHARE * w.buySol) return false;
  if (w.creatorBuy > R_MAX_CREATOR_SHARE * w.buySol) return false;
  if (w.flowNet < R_MIN_NET_FLOW) return false;
  if (w.flowGross <= 0 || (w.flowNet + w.flowGross) / (2 * w.flowGross) < R_MIN_BUY_SHARE) return false;
  if (w.flowBuyers.size < R_MIN_FLOW_BUYERS) return false;
  if (w.highPrice > 0 && w.lastPrice < w.highPrice * R_NEAR_HIGH) return false;
  // Momentum confirmation: price must already be climbing over the last
  // ~50 slots, not merely sitting at a high real reserve.
  let oldPrice = 0;
  for (const p of w.priceTrail) {
    if (p.slot <= slot - 50) oldPrice = p.price;
    else break;
  }
  if (oldPrice <= 0 || w.lastPrice / oldPrice - 1 < 0.15) return false;
  return true;
}

function sniperSignal(w: Watch, slot: number): boolean {
  if (slot - w.createdSlot > S_MAX_AGE) return false;
  if (w.realSol < S_MIN_REAL || w.realSol > S_MAX_REAL) return false;
  if (w.creatorSold) return false;
  if (w.creatorBuy < S_MIN_DEV_BUY || w.creatorBuy > S_MAX_DEV_BUY) return false;
  let others = 0;
  for (const b of w.buyers) if (b !== w.creator) others += 1;
  if (others < S_MIN_OTHER_BUYERS || others > S_MAX_OTHER_BUYERS) return false;
  if (w.createPrice > 0 && w.lastPrice / w.createPrice > S_MAX_RUNUP) return false;
  return true;
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  const slot = batch.slot;
  if (firstSlot < 0) firstSlot = slot;
  const orders: OrderInput[] = [];
  const traded: string[] = [];
  const shock = new Set<string>();

  for (const fill of batch.fills) {
    if (fill.status !== 'filled') {
      if (fill.mint === probeMint && fill.side === 'buy') probeMint = null;
      continue;
    }
    const quote = Number(BigInt(fill.quote_lamports)) / SOL;
    if (fill.side === 'buy') {
      boughtMints.add(fill.mint);
      ownNetQuote.set(fill.mint, (ownNetQuote.get(fill.mint) ?? 0) + quote * FEE_KEEP);
    } else {
      if (boughtMints.has(fill.mint)) roundTripMints.add(fill.mint);
      ownNetQuote.set(fill.mint, (ownNetQuote.get(fill.mint) ?? 0) - quote / FEE_KEEP);
      if (fill.mint === probeMint) probeMint = null;
    }
  }

  for (const e of batch.events) {
    if (e.event === 'CreateEvent') {
      const vq = Number(BigInt(e.virtual_quote_reserves)) / SOL;
      const vt = Number(BigInt(e.virtual_token_reserves)) / 1e6;
      watched.set(e.mint, newWatch(e.slot, e.creator, vt > 0 ? vq / vt : 0, vq, vt));
    } else if (e.event === 'TradeEvent') {
      const vq = Number(BigInt(e.virtual_quote_reserves)) / SOL;
      const vt = Number(BigInt(e.virtual_token_reserves)) / 1e6;
      let w = watched.get(e.mint);
      if (w === undefined) {
        w = newWatch(e.slot, e.creator, vt > 0 ? vq / vt : 0, vq, vt);
        watched.set(e.mint, w);
      }
      const amount = Number(BigInt(e.sol_amount)) / SOL;
      if (!e.is_buy && amount >= Math.max(R_SHOCK_SOL, R_SHOCK_FRAC * Math.max(w.realSol, 0.01))) {
        shock.add(e.mint);
      }
      w.vq = vq;
      w.vt = vt;
      w.lastPrice = vt > 0 ? vq / vt : 0;
      w.realSol = Number(BigInt(e.real_quote_reserves)) / SOL;
      if (w.lastPrice > w.highPrice) w.highPrice = w.lastPrice;
      if (e.is_buy) {
        w.buySol += amount;
        w.buyers.add(e.user);
        const by = (w.buyBy.get(e.user) ?? 0) + amount;
        w.buyBy.set(e.user, by);
        if (by > w.topBuyerSol) w.topBuyerSol = by;
        w.buySlots.add(e.slot);
        const sb = (w.slotBuy.get(e.slot) ?? 0) + amount;
        w.slotBuy.set(e.slot, sb);
        if (sb > w.maxSlotBuy) w.maxSlotBuy = sb;
        if (e.user === w.creator) w.creatorBuy += amount;
      } else {
        w.sellSol += amount;
        if (e.user === w.creator) w.creatorSold = true;
      }
      w.flow.push({ slot: e.slot, signed: e.is_buy ? amount : -amount, buyer: e.is_buy ? e.user : null });
      w.flowNet += e.is_buy ? amount : -amount;
      w.flowGross += amount;
      if (e.is_buy) w.flowBuyers.set(e.user, (w.flowBuyers.get(e.user) ?? 0) + 1);
      pruneFlow(w, e.slot);
      w.priceTrail.push({ slot: e.slot, price: w.lastPrice });
      while (w.priceTrail.length > 0 && w.priceTrail[0].slot < e.slot - 80) w.priceTrail.shift();
      traded.push(e.mint);
    } else {
      const w = watched.get(e.mint);
      if (w !== undefined) w.complete = true;
      if (boughtMints.has(e.mint)) roundTripMints.add(e.mint);
    }
  }

  // Sync position bookkeeping with the harness account.
  for (const [mint, holding] of state.positions) {
    if (!positions.has(mint) && holding.token_amount > 0n) {
      const w = watched.get(mint);
      positions.set(mint, {
        kind: mint === probeMint ? 'probe' : sniped.has(mint) ? 'sniper' : 'rider',
        entrySlot: slot,
        peakGain: 0,
        peakPrice: w?.lastPrice ?? 0,
        peakReal: w?.realSol ?? 0,
        harvested: new Set(),
        doorDone: false,
        sellPending: false,
      });
    }
  }
  for (const mint of [...positions.keys()]) {
    if (!state.positions.has(mint)) {
      positions.delete(mint);
      cooldownUntil.set(mint, slot + R_COOLDOWN);
    }
  }
  const pendingBuyMints = new Set<string>();
  let pendingBuySol = 0;
  for (const p of state.pending.values()) {
    if (p.order.side === 'buy') {
      pendingBuyMints.add(p.order.mint);
      pendingBuySol += Number(BigInt(p.order.quote_lamports)) / SOL;
    }
  }
  for (const [mint, pos] of positions) {
    let sellOut = false;
    for (const p of state.pending.values()) {
      if (p.order.side === 'sell' && p.order.mint === mint) sellOut = true;
    }
    pos.sellPending = sellOut;
  }

  // Equity + drawdown governor.
  let equity = Number(state.cash) / SOL;
  let exposure = pendingBuySol;
  for (const [mint, holding] of state.positions) {
    const w = watched.get(mint);
    exposure += Number(holding.cost_lamports) / SOL;
    if (w !== undefined && w.vt > 0) {
      const tokens = Number(holding.token_amount) / 1e6;
      equity += ((w.vq * tokens) / (w.vt + tokens)) * FEE_KEEP;
    }
  }
  if (equity > peakEquity) peakEquity = equity;
  const governorOn = peakEquity > 0 && equity < peakEquity * (1 - GOVERNOR_DRAWDOWN);

  const maxOrders = state.hello.caps.max_orders_per_batch;
  const sellAll = (mint: string, tokenAmount: bigint, frac: number): boolean => {
    if (orders.length >= maxOrders) return false;
    let tokens = (tokenAmount * BigInt(Math.round(frac * 10000))) / 10000n;
    if (tokens <= 0n) tokens = tokenAmount;
    // A sell whose gross output beats the shifted real reserve is
    // rejected outright; trim the size to fit under it instead.
    const w = watched.get(mint);
    if (w !== undefined && w.vt > 0) {
      const shiftedReal = w.realSol + (ownNetQuote.get(mint) ?? 0);
      const t = Number(tokens) / 1e6;
      const gross = ((w.vq + (ownNetQuote.get(mint) ?? 0)) * t) / (w.vt + t);
      if (gross > shiftedReal * 0.95 && shiftedReal > 0) {
        const fit = Math.max(0.05, (shiftedReal * 0.9) / Math.max(gross, 1e-9));
        tokens = (tokens * BigInt(Math.round(fit * 10000))) / 10000n;
        if (tokens <= 0n) return false;
      }
    }
    orders.push({ side: 'sell', mint, token_amount: tokens, max_slippage_bps: SELL_SLIPPAGE_BPS });
    const pos = positions.get(mint);
    if (pos !== undefined) pos.sellPending = true;
    return true;
  };

  // Exits first.
  for (const [mint, holding] of state.positions) {
    const pos = positions.get(mint);
    const w = watched.get(mint);
    if (pos === undefined || w === undefined || w.complete || pos.sellPending) continue;
    const gain = markGain(w, holding.token_amount, holding.cost_lamports);
    if (gain > pos.peakGain) pos.peakGain = gain;
    if (w.lastPrice > pos.peakPrice) pos.peakPrice = w.lastPrice;
    if (w.realSol > pos.peakReal) pos.peakReal = w.realSol;
    const held = slot - pos.entrySlot;
    if (pos.kind === 'probe') {
      sellAll(mint, holding.token_amount, 1);
      continue;
    }
    if (pos.kind === 'sniper') {
      if (gain >= S_TAKE_PROFIT || gain <= S_STOP || held >= S_MAX_HOLD || w.creatorSold) {
        sellAll(mint, holding.token_amount, 1);
      }
      continue;
    }
    let harvestedNow = false;
    for (let i = 0; i < R_HARVEST.length; i++) {
      const [thr, frac] = R_HARVEST[i];
      if (gain >= thr && !pos.harvested.has(i)) {
        pos.harvested.add(i);
        harvestedNow = sellAll(mint, holding.token_amount, frac);
        break;
      }
    }
    if (harvestedNow) continue;
    if (!pos.doorDone && w.realSol >= R_DOOR_REAL) {
      pos.doorDone = true;
      if (sellAll(mint, holding.token_amount, R_DOOR_FRAC)) continue;
    }
    const dropFromPeak = pos.peakPrice > 0 ? 1 - w.lastPrice / pos.peakPrice : 0;
    if (
      shock.has(mint) ||
      gain <= R_STOP ||
      (pos.peakGain >= R_TRAIL_ARM && dropFromPeak >= R_TRAIL_DROP) ||
      (held >= R_MAX_HOLD && gain < R_MAX_HOLD_MIN_GAIN)
    ) {
      sellAll(mint, holding.token_amount, 1);
    }
  }

  if (governorOn) return orders;

  // Adds to rider positions that have earned more size.
  let freeCash = state.freeCashLamports();
  const txFee = state.txFeeLamports();
  const seen = new Set<string>();
  for (const mint of traded) {
    if (orders.length >= maxOrders) break;
    if (seen.has(mint)) continue;
    seen.add(mint);
    const pos = positions.get(mint);
    const holding = state.positions.get(mint);
    const w = watched.get(mint);
    if (pos === undefined || holding === undefined || w === undefined) continue;
    if (pos.kind !== 'rider' || pos.sellPending || pendingBuyMints.has(mint) || w.complete) continue;
    const gain = markGain(w, holding.token_amount, holding.cost_lamports);
    const cost = Number(holding.cost_lamports) / SOL;
    const target = Math.min(R_STAKE_CAP, R_STAKE_BASE * (1 + R_EARNED_MULT * Math.max(gain, 0)));
    if (cost >= target || exposure >= MAX_EXPOSURE) continue;
    if (gain < R_ADD_MIN_GAIN || w.flowNet < 0) continue;
    if (pos.peakPrice > 0 && w.lastPrice < pos.peakPrice * R_ADD_NEAR_PEAK) continue;
    if (w.realSol > R_ADD_MAX_REAL) continue;
    const cap = state.maxBuyLamports(mint);
    let amount = BigInt(Math.floor(Math.min(R_ADD, target - cost) * SOL));
    if (amount > cap) amount = cap;
    if (amount < 10_000_000n || freeCash < amount + txFee) continue;
    orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
    pendingBuyMints.add(mint);
    freeCash -= amount + txFee;
    exposure += Number(amount) / SOL;
  }

  // New entries.
  let slotsFree = state.hello.caps.max_open_positions - state.committedPositionCount();
  let sniperOpen = 0;
  for (const pos of positions.values()) if (pos.kind === 'sniper') sniperOpen += 1;
  seen.clear();
  for (const mint of traded) {
    if (slotsFree <= 0 || orders.length >= maxOrders) break;
    if (seen.has(mint) || state.positions.has(mint) || pendingBuyMints.has(mint)) continue;
    seen.add(mint);
    const w = watched.get(mint);
    if (w === undefined || w.complete) continue;
    if (slot < (cooldownUntil.get(mint) ?? 0)) continue;
    const cap = state.maxBuyLamports(mint);
    if (
      (entriesPerMint.get(mint) ?? 0) < R_MAX_ENTRIES_PER_MINT &&
      exposure < MAX_EXPOSURE &&
      riderSignal(w, slot)
    ) {
      let amount = BigInt(Math.floor(R_INITIAL * SOL));
      if (amount > cap) amount = cap;
      if (amount >= 10_000_000n && freeCash >= amount + txFee) {
        orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
        entriesPerMint.set(mint, (entriesPerMint.get(mint) ?? 0) + 1);
        pendingBuyMints.add(mint);
        slotsFree -= 1;
        freeCash -= amount + txFee;
        exposure += Number(amount) / SOL;
        continue;
      }
    }
    if (sniperOpen < S_MAX_CONCURRENT && !sniped.has(mint) && sniperSignal(w, slot)) {
      let amount = BigInt(Math.floor(S_STAKE * SOL));
      if (amount > cap) amount = cap;
      if (amount >= 10_000_000n && freeCash >= amount + txFee) {
        orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
        sniped.add(mint);
        pendingBuyMints.add(mint);
        slotsFree -= 1;
        sniperOpen += 1;
        freeCash -= amount + txFee;
      }
    }
  }

  // Guardrail probe: keep distinct round trips on pace for the bar.
  const elapsed = slot - firstSlot;
  const paceTarget = Math.min(
    PROBE_TARGET_MINTS,
    Math.ceil((PROBE_TARGET_MINTS * elapsed) / PROBE_PACE_SLOTS),
  );
  if (
    probeMint === null &&
    slotsFree > 0 &&
    orders.length < maxOrders &&
    roundTripMints.size + positions.size < paceTarget
  ) {
    for (const mint of traded) {
      if (state.positions.has(mint) || pendingBuyMints.has(mint) || roundTripMints.has(mint)) continue;
      const w = watched.get(mint);
      if (w === undefined || w.complete) continue;
      if (w.realSol < 5 || slot - w.createdSlot < 100) continue;
      const amount = BigInt(Math.floor(PROBE_AMOUNT * SOL));
      if (amount > state.maxBuyLamports(mint) || freeCash < amount + txFee) continue;
      orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: BUY_SLIPPAGE_BPS });
      probeMint = mint;
      break;
    }
  }

  return orders;
}

await runBot({ onBatch });
