#!/usr/bin/env node
// ZEC Radar scanner: Hyperliquid ZEC liquidation fans -> Telegram.
// Node 20+, ESM, zero dependencies. Run: node zec-scanner.mjs [--once]
//
// Each tick (default 60 s):
//   1. Free gate: Hyperliquid 1m candles. Price move over 5 min
//      (>= GATE_MOVE_PCT, default 1.2%, still counted for GATE_HOLD_MIN after it ended
//      until an Ironflow call covers it)
//      or a volume spike opens the gate;
//      otherwise Ironflow is NOT called, except a heartbeat call every
//      HEARTBEAT_IRONFLOW_MIN (quiet cascades). Every poll reads from the end of the
//      last fully read poll (okMs), at most max(HEARTBEAT_IRONFLOW_MIN, LOOKBACK_MIN)
//      plus the longest min gap or error backoff and one tick back, so polls are contiguous unless an outage exceeds that cap.
//      Every Ironflow call (liquidations 1 credit
//      a page, SQL 10) spends from one credit bucket (capacity IRONFLOW_BURST): it refills
//      at the free key's monthly remainder spread to the month reset (less
//      IRONFLOW_MONTH_RESERVE), or at IRONFLOW_DAILY_BUDGET a day while that is unknown.
//      Liquidation calls keep a minimum pause of IRONFLOW_MIN_GAP_SEC, NIGHT_MIN_GAP_SEC
//      from NIGHT_START to NIGHT_END (hours, Asia/Bangkok). A poll fetches at most
//      min(IRONFLOW_MAX_PAGES, floor(tokens)) pages (1 credit a page). A cut list is
//      never marked covered (okMs) and keeps ONE unfinished tail (state.ironflow.more).
//      A poll reads the fresh interval since the tail first only for movement newer than
//      the last full fresh read (a new gate extreme, or a >= GATE_MOVE_PCT move in a
//      sliding window of up to WINDOW_MIN closed candles that opened at or after that
//      read, so an older extreme cannot mask a new move); otherwise all pages go to the
//      tail. The tail is dropped when complete or past LOOKBACK_MIN. okMs never passes a
//      window given up unread: it drops to that window's start.
//   2. Ironflow REST: ZEC-PERP liquidations for the last LOOKBACK_MIN.
//   3. Fan detection per side in a sliding 5-min window (USD volume + unique addresses).
//   4. One Telegram alert per episode (HTML: human block + stats in <blockquote expandable>);
//      long fans carry the freshness verdict.
//   5. Taker flow for an alert that is sent, last WINDOW_MIN minutes:
//      free Hyperliquid WebSocket trade tape (aggressor buys minus sells per taker);
//      only when that delta is big in the alert's direction, one Ironflow SQL call
//      (10 credits) replaces it with the exact open-minus-close per wallet, paid only
//      from overflow that would have been discarded at BURST (polling never needs it).
//   6. Balances of labelled exchange addresses (ShieldedScan): snapshot every
//      EXCHANGE_SNAPSHOT_MIN at the source block's time (kept 24 h in state; a block older than
//      EXCHANGE_MAX_LAG_MIN is not used); alerts show the net change since the previous fan
//      (1 h .. 24 h), the exit verdict exactly over the watch window.
//   6. Short fan -> exit watch: at the end of EXIT_WATCH_MIN (on the first tick past it,
//      lag <= one tick) one verdict message: long exit confirmed only when takers cut longs;
//      longs added under the high -> continuation; near zero -> not confirmed.

import { readFile, writeFile, rename } from 'node:fs/promises';
import { pathToFileURL } from 'node:url';
import { createHash, randomUUID } from 'node:crypto';
import http from 'node:http';
import https from 'node:https';

const MIN = 60_000;
const HL_URL = 'https://api.hyperliquid.xyz/info';
const HL_WS_URL = 'wss://api.hyperliquid.xyz/ws';
const IRONFLOW_URL = 'https://api.ironflow.sh/v1/liquidations';
const IRONFLOW_SQL_URL = 'https://api.ironflow.sh/v1/query';
const SHIELDEDSCAN_URL = 'https://api.shieldedscan.xyz/v1';
const USER_AGENT = 'zec-scanner/1.0 (personal GitHub Actions bot)';

// ---------- config ----------
export function loadConfig(env = process.env) {
  const num = (k, d) => {
    const v = env[k];
    if (v === undefined || v === '') return d;
    const n = Number(v);
    return Number.isFinite(n) ? n : d;
  };
  const flag = (k, d) => {
    const v = env[k];
    if (v === undefined || v === '') return d;
    return /^(1|true|yes|on)$/i.test(v);
  };
  return {
    coin: env.HL_COIN || 'ZEC',
    market: env.IRONFLOW_MARKET || 'ZEC-PERP',
    pollIntervalSec: num('POLL_INTERVAL_SEC', 60),
    runDurationSec: num('RUN_DURATION_SEC', 19500),
    tickTimeoutSec: num('TICK_TIMEOUT_SEC', 45),
    gateMovePct: num('GATE_MOVE_PCT', 1.2), // 5-min move that opens the gate
    gateHoldMin: num('GATE_HOLD_MIN', 10), // a qualifying move no Ironflow call has covered yet keeps the gate open this long: a fan that matured while the bucket was empty is still inside the Ironflow lookback
    gateVolRatio: num('GATE_VOL_RATIO', 0), // e.g. 3 = last-5m avg volume x3 vs previous 10 min; 0 = off (costs credits)
    heartbeatIronflowMin: num('HEARTBEAT_IRONFLOW_MIN', 60), // 0 = off
    ironflowMinGapSec: num('IRONFLOW_MIN_GAP_SEC', 120), // min pause between Ironflow liquidation calls
    nightStart: num('NIGHT_START', 3), // Asia/Bangkok hour: from here to NIGHT_END urgency does not matter
    nightEnd: num('NIGHT_END', 6),
    nightMinGapSec: num('NIGHT_MIN_GAP_SEC', 600), // min pause at night; keep <= GATE_HOLD_MIN × 60 so a held gate still gets its poll; 0 = no night mode
    ironflowDailyBudget: num('IRONFLOW_DAILY_BUDGET', 90), // fallback refill, credits per 24 h, while the monthly remainder is unknown (no key, paid plan, no answer yet); 0 = no bucket
    ironflowMonthReserve: num('IRONFLOW_MONTH_RESERVE', 0.05), // share of the monthly remainder kept back at every moment: the pace eases toward the reset instead of hitting zero
    ironflowBurst: num('IRONFLOW_BURST', 120), // bucket capacity, credits: what quiet hours save for a wave (still paced by the min gap)
    lookbackMin: num('LOOKBACK_MIN', 25),
    windowMin: num('WINDOW_MIN', 5),
    minLiqUsd: num('MIN_LIQ_USD', 50_000),
    minLiqAddrs: num('MIN_LIQ_ADDRS', 5),
    maxAgeMin: num('MAX_AGE_MIN', 8),
    maxBouncePct: num('MAX_BOUNCE_PCT', 0.7),
    episodeCooldownMin: num('EPISODE_COOLDOWN_MIN', 20),
    exitWatchMin: num('EXIT_WATCH_MIN', 60),
    exitVerdict: flag('EXIT_VERDICT', true), // verdict message at the end of the exit watch
    alertRetryMin: num('ALERT_RETRY_MIN', 30), // a queued fan alert is retried this long (ttl); after it the alert is dropped and reported in the next alert
    verdictRetryMin: num('VERDICT_RETRY_MIN', 360), // same for the exit verdict (it stays useful much longer)
    exitNeutralZec: num('EXIT_NEUTRAL_ZEC', 50), // |taker net| below this -> "нейтрально"
    exchangeFlows: flag('EXCHANGE_FLOWS', true), // ShieldedScan exchange balance snapshots + line in alerts
    exchangeSnapshotMin: Math.max(1, num('EXCHANGE_SNAPSHOT_MIN', 5)), // snapshot step inside the 60 s loop
    exchangeMaxLagMin: num('EXCHANGE_MAX_LAG_MIN', 15), // source block older than this at fetch time -> snapshot not used
    lowCredits: num('IRONFLOW_LOW_CREDITS', 10),
    lowCreditsBackoffMin: num('IRONFLOW_LOW_BACKOFF_MIN', 60),
    rateLimitBackoffMin: num('IRONFLOW_429_BACKOFF_MIN', 15),
    errorBackoffMin: num('IRONFLOW_ERROR_BACKOFF_MIN', 3),
    maxPages: num('IRONFLOW_MAX_PAGES', 3),
    notifyShorts: flag('NOTIFY_SHORTS', true),
    takerFlow: flag('TAKER_FLOW', true), // taker-flow lines in sent alerts (free trade stream; SQL = 10 credits only past TAKER_IRONFLOW_MIN_ZEC)
    takerTopMinZec: num('TAKER_TOP_MIN_ZEC', 5), // wallet net >= this joins the top group
    takerStrongRatio: num('TAKER_STRONG_RATIO', 0.5), // total net >= ratio x top-group net -> "сильно"
    takerWhaleShare: num('TAKER_WHALE_SHARE', 0.35), // largest wallet > share of top-group net -> one whale
    takerIronflowMinZec: num('TAKER_IRONFLOW_MIN_ZEC', 300), // free aggressor delta >= this in the alert's direction -> Ironflow SQL
    tapeSubTimeoutSec: num('TAPE_SUB_TIMEOUT_SEC', 15), // close and reconnect if the socket does not open or subscribe in this time
    tapeSilenceSec: num('TAPE_SILENCE_SEC', 120), // close and reconnect if no WS message (incl. pong) arrives for this long
    tapeRetrySec: num('TAPE_RETRY_SEC', 5), // pause before a tape reconnect
    sendExpired: flag('SEND_EXPIRED', false), // true = a queued message past its ttl is still sent, marked "протух" (default: dropped, reported in the next alert)
    sendStale: flag('SEND_STALE', true), // false = stale/bounced long fans are only logged
    dryRun: flag('DRY_RUN', false),
    ironflowKey: env.IRONFLOW_API_KEY || '',
    tgToken: env.TG_BOT_TOKEN || '',
    tgChatId: env.TG_CHAT_ID || '',
    statePath: env.STATE_PATH || 'state.json',
  };
}

// ---------- state ----------
// Schema of state.exchanges.snaps: 2 = t is the source block time, x[id][1] = address-set
// fingerprint. A state without it (older cache: t = fetch time, address counts) loses only
// the balance history and src on load.
export const EX_SCHEMA = 2;

export function emptyState() {
  return {
    v: 1,
    fills: [], // deduped liquidation fills {k, ts, side, px, sz, usd, addr}
    episodes: { long: null, short: null },
    lastEpisodeEnd: { long: 0, short: 0 },
    exitWatch: null, // {breachMs, breachPx, untilMs} after a sent short-fan alert
    lastFanMs: null, // breach time of the latest fan, either side
    // ShieldedScan snapshots {t: time of block h, h, x: {id: [zat|null, address-set fingerprint]}}, 24 h;
    // src: newest source block seen {h, t: its time | null, seenMs: last fetch that returned it};
    // lastFetchMs: last stored snapshot (the 5-min step); lastAttemptMs: same-tick guard;
    // blockedUntil: after 429 (Retry-After)
    exchanges: { v: EX_SCHEMA, snaps: [], names: {}, src: null, lastFetchMs: 0, lastAttemptMs: 0, blockedUntil: 0 },
    // remaining/limit: daily credits; month: {remaining, limit, resetMs, atMs} from the last answer (free key);
    // usageTryMs: last GET /v1/usage (free, at most hourly); okMs: everything before it is read (covers
    // the moves before it in the gate); more: the one unfinished tail {fromMs, toMs, cursor|null, freshMs}
    // while it is inside lookback (cursor null = continue by time from fromMs; freshMs = where the next
    // fresh read starts); tokens: credit bucket, ts: its last refill
    ironflow: { lastCallMs: 0, okMs: 0, backoffUntilMs: 0, remaining: null, limit: null, month: null, usageTryMs: 0, lastError: '', tokens: null, ts: 0, surplus: 0, more: null },
    // Telegram messages not yet confirmed: {id, kind, text, createdMs, expireMs, attempts, nextTryMs, status, runId, unknowns, dup, carried, breachMs, side}
    outbox: [],
    // messages whose delivery stayed unconfirmed even after the single marked resend (or were lost): shown once in the next alert
    unconfirmed: [],
    // ids of settled messages {id, atMs}: the same id is never queued twice
    doneIds: [],
    stats: { ticks: 0, ironflowCalls: 0, alerts: 0 },
  };
}

export async function loadState(path) {
  try {
    const s = JSON.parse(await readFile(path, 'utf8'));
    const base = emptyState();
    return {
      ...base, ...s,
      episodes: { ...base.episodes, ...(s.episodes || {}) },
      lastEpisodeEnd: { ...base.lastEpisodeEnd, ...(s.lastEpisodeEnd || {}) },
      ironflow: ((ifs) => { delete ifs.calls; return ifs; })({ ...base.ironflow, ...(s.ironflow || {}) }),
      exchanges: s.exchanges?.v === EX_SCHEMA
        ? { ...base.exchanges, ...s.exchanges, snaps: Array.isArray(s.exchanges.snaps) ? s.exchanges.snaps : [] }
        : { ...base.exchanges, ...(s.exchanges || {}), v: EX_SCHEMA, snaps: [], src: null }, // old snapshot schema
      stats: { ...base.stats, ...(s.stats || {}) },
      fills: Array.isArray(s.fills) ? s.fills : [],
      outbox: Array.isArray(s.outbox) ? s.outbox : [],
      unconfirmed: Array.isArray(s.unconfirmed) ? s.unconfirmed : [],
      doneIds: Array.isArray(s.doneIds) ? s.doneIds : [],
    };
  } catch {
    return emptyState();
  }
}

export async function saveState(path, state) {
  const tmp = `${path}.tmp`;
  await writeFile(tmp, JSON.stringify(state));
  await rename(tmp, path);
}

// ---------- helpers ----------
const sideKey = (side) => (side === 'sell' ? 'long' : side === 'buy' ? 'short' : null);

export function fmtBkk(ms, withDate = false) {
  const d = new Date(ms + 7 * 3600_000);
  const p = (n) => String(n).padStart(2, '0');
  const t = `${p(d.getUTCHours())}:${p(d.getUTCMinutes())}:${p(d.getUTCSeconds())}`;
  return withDate ? `${p(d.getUTCDate())}.${p(d.getUTCMonth() + 1)} ${t}` : t;
}

const fmtUsd = (v) => (v >= 1e6 ? `$${(v / 1e6).toFixed(2)} млн` : `$${(v / 1e3).toFixed(1)}k`);
const fmtPct = (v) => `${v >= 0 ? '+' : '−'}${Math.abs(v).toFixed(2)}%`;
// Signed coin amount: +1 154, −1 090, +5.3, 0.
export function fmtZec(v) {
  const a = Math.abs(v);
  const r = a >= 10 ? Math.round(a) : Math.round(a * 10) / 10;
  if (r === 0) return '0';
  const [i, d] = String(r).split('.');
  return `${v > 0 ? '+' : '−'}${i.replace(/\B(?=(\d{3})+(?!\d))/g, ' ')}${d ? '.' + d : ''}`;
}

export function normalizeFill(r) {
  const side = sideKey(r.side);
  const px = Number(r.price);
  const sz = Number(r.size);
  const ts = Number(r.timestamp);
  if (!side || !Number.isFinite(px) || !Number.isFinite(sz) || !Number.isFinite(ts)) return null;
  return {
    k: `${r.market}|${r.block_number}|${r.sequence}`,
    ts, side, px, sz, usd: px * sz, addr: String(r.address || '').toLowerCase(),
  };
}

// Merge new Ironflow rows into state.fills, dedup by market+block_number+sequence.
export function mergeFills(state, rows, nowMs, keepMin) {
  const seen = new Set(state.fills.map((f) => f.k));
  let added = 0;
  for (const r of rows) {
    const f = normalizeFill(r);
    if (!f || seen.has(f.k)) continue;
    seen.add(f.k);
    state.fills.push(f);
    added++;
  }
  const cutoff = nowMs - keepMin * MIN;
  state.fills = state.fills.filter((f) => f.ts >= cutoff).sort((a, b) => a.ts - b.ts || (a.k < b.k ? -1 : 1));
  return added;
}

// ---------- gate ----------
// candles: Hyperliquid candleSnapshot rows. Only fully closed candles are used.
export function closedCandles(candles, nowMs) {
  return (candles || [])
    .map((c) => ({ t: +c.t, o: +c.o, h: +c.h, l: +c.l, c: +c.c, v: +c.v }))
    .filter((c) => Number.isFinite(c.c) && c.t + MIN <= nowMs)
    .sort((a, b) => a.t - b.t);
}

// hi/lo of the window against its last close; the same measure the gate uses
export function windowMove(w) {
  if (!w?.length) return { close: null, dropPct: 0, risePct: 0, movePct: 0, atMs: null };
  const close = w[w.length - 1].c;
  const hi = Math.max(...w.map((c) => c.h));
  const lo = Math.min(...w.map((c) => c.l));
  const dropPct = ((hi - close) / hi) * 100;
  const risePct = ((close - lo) / lo) * 100;
  const after = (price, key) => w.slice(w.findIndex((c) => c[key] === price));
  const ext = dropPct >= risePct
    ? after(hi, 'h').reduce((m, c) => (c.l < m.l ? c : m))
    : after(lo, 'l').reduce((m, c) => (c.h > m.h ? c : m));
  return { close, dropPct, risePct, movePct: Math.max(dropPct, risePct), atMs: ext.t + MIN };
}

// Best windowMove over sliding windows of up to `windowMin` fully closed candles that
// opened at or after fromMs (a candle that started earlier is excluded). Same length and
// measure as the gate, so this cannot fire where an equivalent gate window would not.
export function moveSince(candles, nowMs, fromMs, windowMin) {
  const w = closedCandles(candles, nowMs).filter((c) => c.t >= fromMs);
  let best = 0;
  for (let i = 0; i < w.length; i++) {
    best = Math.max(best, windowMove(w.slice(Math.max(0, i + 1 - windowMin), i + 1)).movePct);
  }
  return best;
}

export function shouldTriggerGate(candles, nowMs, cfg, ironflowState) {
  const closed = closedCandles(candles, nowMs);
  // moveMs: when the move that opened the gate happened (its extreme reached); null for a heartbeat
  const res = { open: false, reason: 'quiet', movePct: 0, dropPct: 0, risePct: 0, volRatio: 0, priceNow: null, moveMs: null, candles: closed.length };
  const sinceHb = nowMs - (ironflowState?.lastCallMs || 0);
  const hbDue = cfg.heartbeatIronflowMin > 0 && sinceHb >= cfg.heartbeatIronflowMin * MIN;

  if (closed.length) {
    // 5-candle move ending `ago` candles back (hi/lo of the window against its last close);
    // atMs: end of the first candle that reached the move's extreme (lowest low after the high, or highest high after the low)
    const moveEnding = (ago) => windowMove(closed.slice(Math.max(0, closed.length - ago - cfg.windowMin), closed.length - ago));
    const now5 = moveEnding(0);
    res.priceNow = now5.close;
    res.dropPct = now5.dropPct;
    res.risePct = now5.risePct;
    res.movePct = Math.max(now5.dropPct, now5.risePct);
    const prev = closed.slice(0, -cfg.windowMin);
    const last5 = closed.slice(-cfg.windowMin);
    const avg = (a) => a.reduce((s, c) => s + c.v, 0) / a.length;
    if (prev.length >= 3) {
      const base = avg(prev);
      res.volRatio = base > 0 ? avg(last5) / base : 0;
    }
    if (res.movePct >= cfg.gateMovePct) { res.open = true; res.reason = `move ${res.movePct.toFixed(2)}%`; res.moveMs = now5.atMs; }
    else if (cfg.gateVolRatio > 0 && res.volRatio >= cfg.gateVolRatio) { res.open = true; res.reason = `volume x${res.volRatio.toFixed(1)}`; res.moveMs = closed[closed.length - 1].t + MIN; }
    else {
      // the move ended, but a poll that was denied (empty bucket, min gap, night) still finds its fan
      // in the lookback; a move that ended before the last Ironflow call was already covered by it
      const maxAgo = Math.min(cfg.gateHoldMin, closed.length - cfg.windowMin);
      for (let ago = 1; ago <= maxAgo; ago++) {
        if (closed[closed.length - 1 - ago].t + MIN <= (ironflowState?.okMs || 0)) break;
        const m = moveEnding(ago);
        const pct = Math.max(m.dropPct, m.risePct);
        if (pct >= cfg.gateMovePct) { res.open = true; res.reason = `move ${pct.toFixed(2)}% ${ago} мин назад`; res.moveMs = m.atMs; break; }
      }
    }
  } else {
    res.reason = 'no candles';
  }
  if (!res.open && hbDue) { res.open = true; res.reason = 'heartbeat'; }
  return res;
}

const IRONFLOW_DAY_MS = 1440 * MIN;

const fmtTokens = (n) => (Number.isFinite(n) ? n : 0).toFixed(1);
const fmtWait = (ms) => {
  const sec = Math.max(0, Math.ceil(ms / 1000));
  return `${Math.floor(sec / 60)}:${String(sec % 60).padStart(2, '0')}`;
};
const IRONFLOW_USAGE_URL = 'https://api.ironflow.sh/v1/usage';
const USAGE_REFRESH_MS = 60 * MIN;
export const SQL_CREDITS = 10;
export const POLL_CREDITS = 1; // one liquidation page; ironflowAdmit uses this as the token floor
const burstOf = (cfg) => Math.max(1, Number(cfg.ironflowBurst) || 0);
const bucketOn = (cfg) => cfg.ironflowDailyBudget > 0;

// The monthly quota of the last answer while it is current (null past its reset or when never seen).
export const liveMonth = (ifs, nowMs) => (ifs.month && nowMs < ifs.month.resetMs ? ifs.month : null);

// Credits per ms: the monthly remainder (less the reserve) spread evenly to the reset; the fixed
// daily budget only while the remainder is unknown.
export function refillRate(cfg, ifs, nowMs) {
  if (!bucketOn(cfg)) return 0;
  const m = liveMonth(ifs, nowMs);
  if (!m) return cfg.ironflowDailyBudget / IRONFLOW_DAY_MS;
  const keep = Math.min(Math.max(cfg.ironflowMonthReserve, 0), 1);
  return (Math.max(0, m.remaining) * (1 - keep)) / Math.max(m.resetMs - nowMs, 60 * MIN);
}

// Daily and monthly credits from an Ironflow answer: the body's `credits` {daily, monthly}
// (list answers, SQL, /v1/usage) or the X-Credits-* headers (every keyed answer).
export function noteCredits(ifs, credits, headers, nowMs) {
  const h = (k) => { const v = headers?.get?.(k); return v == null || v === '' ? null : Number(v); };
  const d = credits?.daily, m = credits?.monthly;
  const dRem = d?.remaining ?? h('x-credits-daily-remaining');
  if (Number.isFinite(dRem)) {
    ifs.remaining = dRem;
    const lim = d?.limit ?? h('x-credits-daily-limit');
    if (Number.isFinite(lim)) ifs.limit = lim;
  }
  const mRem = m?.remaining ?? h('x-credits-monthly-remaining');
  const hReset = h('x-credits-monthly-reset');
  const mReset = m?.resets_at ? Date.parse(m.resets_at) : hReset != null ? hReset * 1000 : NaN;
  if (Number.isFinite(mRem) && Number.isFinite(mReset)) {
    const lim = m?.limit ?? h('x-credits-monthly-limit');
    ifs.month = { remaining: mRem, limit: Number.isFinite(lim) ? lim : null, resetMs: mReset, atMs: nowMs };
  }
}

// What is left of the quota that runs out first (null = unknown).
export function creditsLeft(ifs, nowMs) {
  const m = liveMonth(ifs, nowMs);
  const v = [ifs.remaining, m?.remaining].filter(Number.isFinite);
  return v.length ? Math.min(...v) : null;
}

// Free GET /v1/usage when no answer told the monthly remainder for an hour (start, quiet hours,
// month reset). At most one try an hour; any failure only leaves the fallback rate. Never throws.
export async function refreshUsage(fetchFn, cfg, ifs, nowMs, log = console.log) {
  if (!cfg.ironflowKey || !bucketOn(cfg)) return;
  if (nowMs - Math.max(liveMonth(ifs, nowMs)?.atMs || 0, ifs.usageTryMs || 0) < USAGE_REFRESH_MS) return;
  ifs.usageTryMs = nowMs;
  try {
    const r = await fetchFn(IRONFLOW_USAGE_URL, { headers: { accept: 'application/json', 'user-agent': USER_AGENT, ...ironflowAuth(cfg) }, signal: AbortSignal.timeout(10_000) });
    if (!r.ok) { log(`Ironflow usage: HTTP ${r.status}`); return; }
    noteCredits(ifs, (await r.json())?.credits, r.headers, nowMs);
  } catch (e) {
    log(`Ironflow usage failed: ${e?.message || e}`);
  }
}

// Bangkok hour (UTC+7, no DST) whatever the runner's TZ.
export function isNight(cfg, nowMs) {
  if (!(cfg.nightMinGapSec > 0) || cfg.nightStart === cfg.nightEnd) return false;
  const h = (nowMs / 3600_000 + 7) % 24;
  return cfg.nightStart < cfg.nightEnd ? h >= cfg.nightStart && h < cfg.nightEnd : h >= cfg.nightStart || h < cfg.nightEnd;
}
const minGapSec = (cfg, nowMs) => (isNight(cfg, nowMs) ? Math.max(cfg.ironflowMinGapSec, cfg.nightMinGapSec) : cfg.ironflowMinGapSec);


// Fill the bucket up to BURST (never above what the month has left) by elapsed time.
// Missing tokens (migrated state) starts full.
export function refillIronflow(ifs, cfg, nowMs) {
  const m = liveMonth(ifs, nowMs);
  const burst = m ? Math.min(burstOf(cfg), Math.max(0, m.remaining)) : burstOf(cfg);
  if (!Number.isFinite(ifs.tokens)) {
    ifs.tokens = burst;
    ifs.ts = nowMs;
    return ifs.tokens;
  }
  if (!Number.isFinite(ifs.ts) || ifs.ts <= 0 || nowMs < ifs.ts) {
    ifs.ts = nowMs;
  } else if (nowMs > ifs.ts) {
    const rate = refillRate(cfg, ifs, nowMs);
    if (rate > 0) {
      const add = (nowMs - ifs.ts) * rate;
      const room = Math.max(0, burst - ifs.tokens);
      if (add > room) {
        ifs.tokens = burst;
        ifs.surplus = Math.min(burst, Math.max(0, ifs.surplus || 0) + (add - room));
      } else {
        ifs.tokens += add;
      }
    }
    ifs.ts = nowMs;
  }
  if (!Number.isFinite(ifs.surplus) || ifs.surplus < 0) ifs.surplus = 0;
  if (ifs.surplus > burst) ifs.surplus = burst;
  if (ifs.tokens > burst) ifs.tokens = burst;
  if (ifs.tokens < 0) ifs.tokens = 0;
  return ifs.tokens;
}

// Pages this poll may fetch: 1 credit each, never more than MAX_PAGES or floor(tokens).
export function ironflowPageBudget(cfg, ifs, nowMs) {
  const cap = Math.max(1, cfg.maxPages);
  if (!bucketOn(cfg)) return cap;
  refillIronflow(ifs, cfg, nowMs);
  return Math.min(cap, Math.max(POLL_CREDITS, Math.floor(ifs.tokens)));
}

// Unfinished liquidation list still inside lookback, or null (and then the caller clears ifs.more).
export function ironflowMore(ifs, nowMs, cfg) {
  const m = ifs?.more;
  if (!m || !Number.isFinite(m.fromMs) || !Number.isFinite(m.toMs) || !Number.isFinite(m.freshMs)) return null;
  if (nowMs - m.toMs > cfg.lookbackMin * MIN) return null;
  return m;
}

// Spend `credits` from the bucket (a liquidation page 1, SQL 10).
export function spendIronflow(ifs, cfg, nowMs, credits = 1) {
  refillIronflow(ifs, cfg, nowMs);
  if (bucketOn(cfg)) ifs.tokens = Math.max(0, ifs.tokens - credits);
}

// Whether this tick may call Ironflow. reason is appended to the gate line when not ok.
export function ironflowAdmit(state, cfg, nowMs) {
  const ifs = state.ironflow;
  refillIronflow(ifs, cfg, nowMs);
  if (nowMs < (ifs.backoffUntilMs || 0)) {
    return { ok: false, reason: `Ironflow backoff до ${fmtBkk(ifs.backoffUntilMs)}` };
  }
  const gapSec = minGapSec(cfg, nowMs);
  if (gapSec > 0 && nowMs - (ifs.lastCallMs || 0) < gapSec * 1000) {
    const wait = (ifs.lastCallMs || 0) + gapSec * 1000 - nowMs;
    return { ok: false, reason: `Ironflow: пауза между запросами${isNight(cfg, nowMs) ? ' (ночь)' : ''}, следующий через ${fmtWait(wait)}` };
  }
  if (bucketOn(cfg) && ifs.tokens < POLL_CREDITS) {
    const rate = refillRate(cfg, ifs, nowMs);
    const wait = rate > 0 ? (POLL_CREDITS - ifs.tokens) / rate : Infinity;
    return { ok: false, reason: `бюджет Ironflow: кредитов ${fmtTokens(ifs.tokens)} из ${burstOf(cfg)}, следующий ${Number.isFinite(wait) ? `через ${fmtWait(wait)}` : 'после сброса месяца'}` };
  }
  return { ok: true, reason: '' };
}

export function formatIronflowDiag(state, cfg, nowMs) {
  const ifs = state.ironflow;
  refillIronflow(ifs, cfg, nowMs);
  const m = liveMonth(ifs, nowMs);
  const credits = (ifs.remaining != null ? ` credits=${ifs.remaining}${ifs.limit != null ? '/' + ifs.limit : ''}` : '') +
    (m ? ` month=${m.remaining}${m.limit != null ? '/' + m.limit : ''}` : '');
  if (!bucketOn(cfg)) return `Ironflow без лимита${credits}`;
  const perDay = refillRate(cfg, ifs, nowMs) * IRONFLOW_DAY_MS;
  return `Ironflow bucket ${fmtTokens(ifs.tokens)}/${burstOf(cfg)} +${perDay.toFixed(0)}/d surplus=${fmtTokens(ifs.surplus || 0)}${m ? '' : ' (fallback)'}${isNight(cfg, nowMs) ? ' night' : ''}${credits}`;
}

// ---------- fan detection ----------
// First moment (fill time t) after sinceMs when the window (t-5m, t] reaches
// both thresholds. Only fills newer than sinceMs count.
export function detectFan(fills, side, cfg, sinceMs = 0) {
  const arr = fills.filter((f) => f.side === side && f.ts > sinceMs).sort((a, b) => a.ts - b.ts);
  const win = cfg.windowMin * MIN;
  let lo = 0;
  let vol = 0;
  const addrCount = new Map();
  for (let hi = 0; hi < arr.length; hi++) {
    const f = arr[hi];
    vol += f.usd;
    addrCount.set(f.addr, (addrCount.get(f.addr) || 0) + 1);
    while (arr[lo].ts <= f.ts - win) {
      const o = arr[lo++];
      vol -= o.usd;
      const n = addrCount.get(o.addr) - 1;
      if (n) addrCount.set(o.addr, n); else addrCount.delete(o.addr);
    }
    // include every fill with the same timestamp (one liquidation batch)
    if (hi + 1 < arr.length && arr[hi + 1].ts === f.ts) continue;
    if (vol >= cfg.minLiqUsd && addrCount.size >= cfg.minLiqAddrs) {
      return { triggered: true, side, breachMs: f.ts, breachPx: f.px, vol, addrs: addrCount.size, firstMs: arr[lo].ts, idx: hi };
    }
  }
  return { triggered: false, side, fills: arr.length };
}

// Fills of one side that continue the episode (gap between fills <= cooldown).
function extendEpisode(ep, fills, side, cfg) {
  const gap = cfg.episodeCooldownMin * MIN;
  const addrs = new Set(ep.addrList || []);
  const keys = new Set(ep.keys || []);
  for (const f of fills) {
    if (f.side !== side || f.ts < ep.lastFillMs || keys.has(f.k)) continue;
    if (f.ts - ep.lastFillMs > gap) break;
    keys.add(f.k);
    ep.lastFillMs = f.ts;
    ep.totalUsd += f.usd;
    ep.fills++;
    addrs.add(f.addr);
  }
  ep.addrList = [...addrs];
  ep.keys = [...keys];
}

export function freshness(ep, priceNow, nowMs, cfg) {
  const ageMin = (nowMs - ep.breachMs) / MIN;
  const shiftPct = priceNow ? ((priceNow - ep.breachPx) / ep.breachPx) * 100 : 0;
  const stale = ageMin > cfg.maxAgeMin;
  const bounced = shiftPct > cfg.maxBouncePct;
  return { ageMin, shiftPct, stale, bounced, fresh: !stale && !bounced };
}

// ---------- message ----------
// Every alert / verdict = ONE Telegram message (parse_mode HTML): a short human block on top and
// all numbers once as stable "key: value" rows in <blockquote expandable> below. All text escaped.
// Over the 4096 limit only stats rows are dropped (from the end), never the human block.
export const TG_LIMIT = 4096;
export const escHtml = (v) => String(v).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');

export function renderMessage(human, stats, limit = TG_LIMIT) {
  let head = escHtml(human.join('\n'));
  if (head.length > limit) head = head.slice(0, limit - 1).replace(/&[a-z]*$/, '') + '…';
  const rows = stats.map(([k, v]) => `${escHtml(k)}: ${escHtml(v)}`);
  const wrap = (r) => (r.length ? `${head}\n<blockquote expandable>${r.join('\n')}</blockquote>` : head);
  for (let n = rows.length; n > 0; n--) {
    const r = n === rows.length ? rows : [...rows.slice(0, n - 1), `урезано: ${rows.length - n + 1} строк`];
    if (wrap(r).length <= limit) return wrap(r);
  }
  return head;
}

const cap = (t) => t.charAt(0).toUpperCase() + t.slice(1);
const absZec = (v) => fmtZec(Math.abs(v)).replace('+', '');
// 1 кошелёк, 2 кошелька, 5 кошельков (and 21 / 22 / 25).
function walletWord(n) {
  const m = Math.abs(n) % 100, d = m % 10;
  if (m > 10 && m < 20) return 'кошельков';
  if (d === 1) return 'кошелёк';
  if (d >= 2 && d <= 4) return 'кошелька';
  return 'кошельков';
}
const fmtCredits = (c) => (c?.remaining == null ? 'остаток неизвестен' : `${c.remaining}${c.limit ? `/${c.limit}` : ''}`) +
  (c?.month ? ` · месяц ${c.month.remaining}${c.month.limit ? `/${c.month.limit}` : ''}` : '');
const creditsOf = (ifs, nowMs) => ({ remaining: ifs.remaining, limit: ifs.limit, month: liveMonth(ifs, nowMs) });
const nowRow = (nowMs) => ['время', `${fmtBkk(nowMs, true)} (UTC+7)`];

// One phrase for the top line of a fan alert, from the taker flow (thresholds as in the verdict).
function fanConclusion(kind, flow, cfg, fr) {
  if (kind === 'long' && fr.bounced) return '⛔ Цена уже ушла вверх — сигнал запоздал';
  if (!flow) return '⚪ Нет данных тейкеров';
  if (flow.mode === 'exact') {
    if (flow.total <= 0) return kind === 'short' ? '🟠 Похоже на выход: лонги не добирают' : '🟡 Шорты не добирают';
    const strong = flow.topN > 0 && flow.total >= cfg.takerStrongRatio * flow.topNet;
    return kind === 'short' ? (strong ? '🟢 Продолжение: лонги добирают' : '🟡 Лонги добирают слабо')
      : (strong ? '🔴 Продолжение вниз: шорты добирают' : '🟠 Шорты добирают слабо');
  }
  if (!flow.complete) return '⚪ Мало данных тейкеров (неполное окно)';
  if (flow.delta <= -cfg.exitNeutralZec) return kind === 'short' ? '🟠 Похоже на выход: перевес продаж' : '🔴 Перевес продаж';
  if (flow.delta >= cfg.exitNeutralZec) return kind === 'short' ? '🟡 Перевес покупок, открытия не подтверждены' : '🟡 Перевес покупок';
  return '⚪ Тейкеры около нуля';
}

// Ironflow list not read to the end (page budget, MAX_PAGES or has_more without a cursor).
export function formatLiqCoverage({ pages }) {
  return `неполная выборка: прочитано ${pages} стр., список не дочитан`;
}

export function formatAlert(kind, ep, ctx) {
  const { priceNow, cfg, credits, nowMs } = ctx;
  const fr = freshness(ep, priceNow, nowMs, cfg);
  const tk = ctx.flow ? formatTakerFlow(ctx.flow, cfg, kind) : null;
  const human = [fanConclusion(kind, ctx.flow, cfg, fr),
    `ZEC · веер ликвидаций ${kind === 'long' ? 'ЛОНГОВ' : 'ШОРТОВ'} (Hyperliquid)`,
    `Пробой: ${fmtBkk(ep.breachMs)}•${ep.breachPx.toFixed(2)}$`,
    `Сумма: ${fmtUsd(ep.vol)} · ${ep.addrs} адр за ${cfg.windowMin} мин`];
  if (tk) human.push(tk.human);
  if (kind === 'short' && cfg.exitVerdict) human.push('Итог по выходу из лонгов придёт в конце окна наблюдения');
  const stats = [['сигнал', `веер ликвидаций ${kind === 'long' ? 'лонгов' : 'шортов'}`],
    ['пробой', fmtBkk(ep.breachMs)], ['цена пробоя', ep.breachPx.toFixed(2)],
    ['цена сейчас', priceNow ? priceNow.toFixed(2) : '—'], ['сдвиг цены', fmtPct(fr.shiftPct)],
    ['прошло после ликвидаций', `${fr.ageMin.toFixed(1)} мин`],
    ['сумма ликвидаций', fmtUsd(ep.vol)], ['адресов', String(ep.addrs)], ['окно веера', `${cfg.windowMin} мин`]];
  if (ctx.liqTruncated) stats.push(['ликвидации покрытие', formatLiqCoverage(ctx.liqTruncated)]);
  if (kind === 'long' && fr.bounced) stats.push(['статус', `ушла вверх (${fmtPct(fr.shiftPct)} > ${cfg.maxBouncePct}%)`]);
  if (kind === 'short') stats.push(['окно наблюдения', `до ${fmtBkk(ep.breachMs + cfg.exitWatchMin * MIN).slice(0, 5)} (${cfg.exitWatchMin} мин)`]);
  if (tk) stats.push(...tk.stats);
  if (ctx.exRows) stats.push(...ctx.exRows);
  for (const u of ctx.unconfirmed || []) stats.push(['недоставлено ранее', `${u.kind} ${fmtBkk(u.atMs, true)}: ${u.why}`]);
  stats.push(['Ironflow кредиты', fmtCredits(credits)], nowRow(nowMs));
  return renderMessage(human, stats);
}

// ---------- taker flow ----------
// Short fan (price squeezed up) -> long opens; long fan -> short opens.
const flowDir = (kind) => (kind === 'short' ? 'Long' : 'Short');

// One SQL statement, one result row. Per taker wallet in [fromMs, toMs):
// net = size of 'Open <Dir>' minus size of 'Close <Dir>' (flips and liquidation fills excluded).
export function takerFlowSql(cfg, kind, fromMs, toMs) {
  const d = flowDir(kind);
  const top = Number(cfg.takerTopMinZec);
  return `WITH w AS (SELECT address, sumIf(size, direction = 'Open ${d}') - sumIf(size, direction = 'Close ${d}') AS net ` +
    `FROM hl.fills WHERE market = '${cfg.market}' AND ts >= fromUnixTimestamp64Milli(toInt64(${Math.floor(fromMs)})) ` +
    `AND ts < fromUnixTimestamp64Milli(toInt64(${Math.floor(toMs)})) AND is_taker AND NOT is_liquidation GROUP BY address) ` +
    `SELECT countIf(net != 0) AS wallets, sum(net) AS total, countIf(net >= ${top}) AS top_n, ` +
    `sumIf(net, net >= ${top}) AS top_net, maxIf(net, net >= ${top}) AS top_max, sumIf(net, net < ${top}) AS rest_net FROM w`;
}

// Ironflow /v1/query answer -> {wallets,total,topN,topNet,topMax,restNet} or null.
export function parseTakerFlow(j) {
  const cols = (j?.columns || []).map((c) => c.name);
  const row = j?.rows?.[0];
  if (!row || !cols.length) return null;
  const v = (name) => Number(row[cols.indexOf(name)]);
  const f = { wallets: v('wallets'), total: v('total'), topN: v('top_n'), topNet: v('top_net'), topMax: v('top_max'), restNet: v('rest_net') };
  return Object.values(f).every(Number.isFinite) ? f : null;
}

// Taker flow -> human line(s) (sign spelled out in words) + stats rows. kind: fan side
// ('short' -> longs are counted, 'long' -> shorts).
// Ironflow breakdown is net (open − close) per wallet, not gross opens. The header spells the
// overall net in words; a second line gives the top / rest / total figures, all as net.
export function formatTakerNetLine(f, cfg, pos) {
  const thr = `≥ +${cfg.takerTopMinZec} ZEC`;
  const parts = [];
  if (f.topN > 0) parts.push(`${f.topN} ${walletWord(f.topN)} ${thr}: ${fmtZec(f.topNet)}`);
  else parts.push(`кошельков ${thr} нет`);
  const restKnown = Number.isFinite(Number(f.wallets)) && Number.isFinite(Number(f.topN));
  const restVal = fmtZec(Number.isFinite(Number(f.restNet)) ? f.restNet : 0);
  parts.push(restKnown ? `остальные ${Number(f.wallets) - Number(f.topN)}: ${restVal}` : `остальные: ${restVal}`);
  parts.push(`всего: ${fmtZec(f.total)} ZEC`);
  return `${pos} тейкеров, нетто (открыли − закрыли): ${parts.join('; ')}`;
}

export function formatTakerFlow(f, cfg, kind = f.kind) {
  if (f.mode === 'agg') {
    const words = f.delta < 0 ? `Тейкеры продают: продаж на ${absZec(f.delta)} ZEC больше, чем покупок`
      : f.delta > 0 ? `Тейкеры покупают: покупок на ${absZec(f.delta)} ZEC больше, чем продаж` : 'Тейкеры: покупки и продажи поровну';
    const stats = [['тейкеры источник', 'WS (покупки−продажи, не открытия)'], ['тейкеры дельта', `${fmtZec(f.delta)} ZEC`], ['тейкеры кошельков', String(f.takers)]];
    if (f.topShare != null) stats.push(['доля кита', `${(f.topShare * 100).toFixed(1)}%${f.topShare > cfg.takerWhaleShare ? ' (держится на одном ките)' : ''}`]);
    stats.push(['тейкеры покрытие', f.complete ? 'полное' : `неполное окно: ${f.coveredMin.toFixed(1)} из ${cfg.windowMin} мин`]);
    return { human: `${words} · ${f.takers} кош. в сделках`, stats };
  }
  const pos = kind === 'short' ? 'лонги' : 'шорты', posGen = kind === 'short' ? 'лонгов' : 'шортов';
  const stats = [['тейкеры источник', `Ironflow (${pos}, откр.−закр.)`]];
  const empty = f.wallets === 0 || (f.wallets == null && !(f.topN) && !f.total && !f.restNet);
  if (empty) {
    stats.push(['тейкеры дельта', '0 ZEC'], ['тейкеры оценка', 'чистых открытий/закрытий нет']);
    return { human: `Тейкеры: чистых открытий и закрытий ${posGen} нет`, stats };
  }
  const mark = f.total <= 0 ? 'нет притока'
    : f.topN > 0 && f.total >= cfg.takerStrongRatio * f.topNet ? 'сильно' : 'слабо';
  const words = f.total > 0 ? `открыли на ${absZec(f.total)} ZEC больше, чем закрыли` : f.total < 0 ? `закрыли на ${absZec(f.total)} ZEC больше, чем открыли` : 'открыли столько же, сколько закрыли';
  const markHuman = f.total <= 0 ? 'притока нет' : `приток ${mark === 'сильно' ? 'сильный' : 'слабый'}`;
  const net = formatTakerNetLine(f, cfg, pos);
  stats.push(['тейкеры оценка', mark]);
  if (f.wallets != null && f.wallets !== '') stats.push(['тейкеры кошельков', String(f.wallets)]);
  if (f.topN > 0 && f.topNet > 0) {
    const share = f.topMax / f.topNet;
    stats.push(['доля кита', `${(share * 100).toFixed(1)}% нетто группы${share > cfg.takerWhaleShare ? ' (держится на одном ките)' : ''}`]);
  }
  return { human: `${cap(pos)} тейкеров: ${words} — ${markHuman}\n${net}`, stats };
}

// Never throws: any failure -> null, the caller keeps the free aggressor delta.
// toMs = end of the counted window (the watch end for the exit verdict); nowMs = the tick (bucket time).
export async function fetchTakerFlow(fetchFn, cfg, ifs, kind, toMs, log = console.log, nowMs = toMs) {
  if (!/^[A-Za-z0-9:_\-\/]+$/.test(cfg.market)) return null;
  const left = creditsLeft(ifs, nowMs);
  if (left != null && left <= cfg.lowCredits + SQL_CREDITS) { log(`taker flow skipped: credits ${left}`); return null; }
  // SQL is paid from overflow banked at BURST, never from the poll tokens.
  refillIronflow(ifs, cfg, nowMs);
  if (bucketOn(cfg) && (ifs.surplus || 0) < SQL_CREDITS) {
    log(`taker flow skipped: surplus ${fmtTokens(ifs.surplus || 0)} < ${SQL_CREDITS}`);
    return null;
  }
  if (bucketOn(cfg)) ifs.surplus -= SQL_CREDITS;
  try {
    const j = await postJson(fetchFn, IRONFLOW_SQL_URL, { sql: takerFlowSql(cfg, kind, toMs - cfg.windowMin * MIN, toMs) }, 10_000, ironflowAuth(cfg));
    noteCredits(ifs, j.credits, null, nowMs);
    const f = parseTakerFlow(j);
    if (!f) { log('taker flow: unexpected answer'); return null; }
    return { ...f, kind, mode: 'exact' };
  } catch (e) {
    log(`taker flow failed: ${e?.message || e}`);
    return null;
  }
}

// ---------- free trade tape (Hyperliquid WebSocket "trades") ----------
// WsTrade: side B = buyer crossed (taker), A = seller crossed; users = [buyer, seller].
export function createTape() { return { trades: new Map(), connectedMs: null }; }

export function tapeAdd(tape, rows, nowMs, keepMs) {
  for (const t of rows || []) {
    const ts = Number(t.time), sz = Number(t.sz);
    if (!Number.isFinite(ts) || !Number.isFinite(sz) || (t.side !== 'B' && t.side !== 'A') || !Array.isArray(t.users)) continue;
    const taker = String(t.side === 'B' ? t.users[0] : t.users[1]).toLowerCase();
    tape.trades.set(`${ts}|${t.tid}`, { ts, d: t.side === 'B' ? sz : -sz, taker });
  }
  for (const [k, t] of tape.trades) if (t.ts < nowMs - keepMs) tape.trades.delete(k);
}

// Aggressor delta in [fromMs, toMs) since the stream (re)connected; null when it is down.
export function aggressorFlow(tape, fromMs, toMs, excludeAddrs = new Set()) {
  if (tape?.connectedMs == null || tape.connectedMs >= toMs) return null;
  const start = Math.max(fromMs, tape.connectedMs);
  const net = new Map();
  for (const t of tape.trades.values()) {
    if (t.ts < start || t.ts >= toMs || excludeAddrs.has(t.taker)) continue;
    net.set(t.taker, (net.get(t.taker) || 0) + t.d);
  }
  let delta = 0;
  for (const v of net.values()) delta += v;
  const same = [...net.values()].filter((v) => v * delta > 0).map(Math.abs);
  const sameSum = same.reduce((a, b) => a + b, 0);
  return {
    mode: 'agg', delta, takers: net.size,
    topShare: sameSum > 0 ? Math.max(...same) / sameSum : null,
    complete: start === fromMs, coveredMin: (toMs - start) / MIN,
  };
}

// Free layer first; Ironflow SQL only for a big delta in the alert's direction. Never throws.
// anySign: the exit verdict needs the exact numbers for a big delta of either sign.
// toMs: window end (default now); the exit verdict passes the watch end so a late check
// counts exactly [end − WINDOW_MIN, end) in both the tape and the SQL.
export async function takerFlow({ fetchFn, cfg, ifs, tape, kind, nowMs, toMs = nowMs, fills, log, anySign = false }) {
  if (!cfg.takerFlow || !tape) return null;
  try {
    const fromMs = toMs - cfg.windowMin * MIN;
    const liquidated = new Set(fills.filter((f) => f.ts >= fromMs && f.ts < toMs).map((f) => f.addr));
    const agg = aggressorFlow(tape, fromMs, toMs, liquidated);
    if (!agg) { log('taker flow: trade stream down'); return null; }
    log(`taker flow ${kind}: aggressor delta ${agg.delta.toFixed(2)} ZEC, ${agg.takers} takers, covered ${agg.coveredMin.toFixed(1)} min`);
    const dirDelta = kind === 'short' ? agg.delta : -agg.delta;
    if ((anySign ? Math.abs(dirDelta) : dirDelta) >= cfg.takerIronflowMinZec) return (await fetchTakerFlow(fetchFn, cfg, ifs, kind, toMs, log, nowMs)) || agg;
    return agg;
  } catch (e) {
    log(`taker flow failed: ${e?.message || e}`);
    return null;
  }
}

// Keeps a live WebSocket subscription. Reconnects after TAPE_RETRY_SEC on close,
// if open/subscribe does not finish in TAPE_SUB_TIMEOUT_SEC, or if the socket
// goes silent (no message, including pong to the 30 s ping) for TAPE_SILENCE_SEC.
// Window counts only from the last confirmed subscribe. One pending reconnect
// at a time; teardown detaches the old socket so a late event cannot touch state.
export function startTape(cfg, log = console.log, WS = globalThis.WebSocket) {
  const tape = createTape();
  if (typeof WS !== 'function') { log('trade tape: no WebSocket in this Node'); return { tape, close() {} }; }
  const keepMs = (2 * cfg.windowMin + 1) * MIN; // window + up to WINDOW_MIN late exit check + 1 min
  const subTimeoutMs = Math.max(1, (cfg.tapeSubTimeoutSec ?? 15) * 1000);
  const silenceMs = Math.max(1, (cfg.tapeSilenceSec ?? 120) * 1000);
  const retryMs = Math.max(1, (cfg.tapeRetrySec ?? 5) * 1000);
  let ws = null, ping = null, retry = null, openTimer = null, subTimer = null, silenceTimer = null, closed = false;

  const clearWatch = () => {
    clearTimeout(openTimer); openTimer = null;
    clearTimeout(subTimer); subTimer = null;
    clearTimeout(silenceTimer); silenceTimer = null;
    clearInterval(ping); ping = null;
  };
  const teardown = () => {
    tape.connectedMs = null;
    clearWatch();
    const socket = ws;
    ws = null;
    if (!socket) return;
    socket.onopen = socket.onmessage = socket.onerror = socket.onclose = null;
    try { socket.close(); } catch {}
  };
  const scheduleReconnect = (reason) => {
    if (closed || retry) return;
    log(`trade tape: ${reason}, retry in ${retryMs / 1000} s`);
    retry = setTimeout(() => { retry = null; if (!closed) connect(); }, retryMs);
  };
  const drop = (reason) => { teardown(); scheduleReconnect(reason); };
  const armSilence = () => {
    clearTimeout(silenceTimer);
    silenceTimer = setTimeout(() => drop('silence'), silenceMs);
  };

  const connect = () => {
    if (closed) return;
    if (ws) teardown();
    log('trade tape: connecting');
    let socket;
    try { socket = new WS(HL_WS_URL); } catch (e) {
      log(`trade tape: error ${e?.message || e}`);
      scheduleReconnect('connect failed');
      return;
    }
    ws = socket;
    openTimer = setTimeout(() => drop('open timeout'), subTimeoutMs);
    socket.onopen = () => {
      if (ws !== socket) return;
      clearTimeout(openTimer); openTimer = null;
      log('trade tape: open');
      try { socket.send(JSON.stringify({ method: 'subscribe', subscription: { type: 'trades', coin: cfg.coin } })); }
      catch { drop('send failed'); return; }
      subTimer = setTimeout(() => drop('subscribe timeout'), subTimeoutMs);
      ping = setInterval(() => { try { socket.send(JSON.stringify({ method: 'ping' })); } catch {} }, 30_000);
      armSilence();
    };
    socket.onmessage = (e) => {
      if (ws !== socket) return;
      armSilence();
      let m; try { m = JSON.parse(e.data); } catch { return; }
      if (m.channel === 'subscriptionResponse') {
        if (tape.connectedMs == null) {
          log('trade tape: subscribed');
          tape.connectedMs = Date.now();
        }
        clearTimeout(subTimer); subTimer = null;
      } else if (m.channel === 'trades' && tape.connectedMs != null) {
        tapeAdd(tape, m.data, Date.now(), keepMs);
      }
    };
    socket.onerror = (e) => {
      if (ws !== socket) return;
      const msg = e?.message || e?.error?.message || '';
      log(msg ? `trade tape: error ${msg}` : 'trade tape: error');
    };
    socket.onclose = (e) => {
      if (ws !== socket) return;
      const code = e?.code, reason = e?.reason ? String(e.reason) : '';
      log(`trade tape: close${code != null ? ' ' + code : ''}${reason ? ' ' + reason : ''}`);
      teardown();
      scheduleReconnect('disconnected');
    };
  };

  connect();
  return {
    tape,
    close() {
      closed = true;
      clearTimeout(retry); retry = null;
      teardown();
    },
  };
}

// ---------- exit watch verdict ----------
// Only CLOSED 1m candles inside the watch (t >= breach, t + 1 min <= end) -> peak before
// the last window, high of the last window. Not enough candles -> null ("нет данных").
export function watchHighs(candles, w, cfg) {
  const lastFrom = w.untilMs - cfg.windowMin * MIN;
  const rows = (candles || []).map((c) => ({ t: +c.t, h: +c.h, c: +c.c }))
    .filter((c) => Number.isFinite(c.h) && Number.isFinite(c.c) && c.t >= w.breachMs && c.t + MIN <= w.untilMs).sort((a, b) => a.t - b.t);
  const before = rows.filter((c) => c.t < lastFrom).map((c) => c.h);
  const last = rows.filter((c) => c.t >= lastFrom).map((c) => c.h);
  if (!before.length || !last.length) return null;
  const peak = Math.max(...before), lastHigh = Math.max(...last);
  return { peak, lastHigh, renewed: lastHigh > peak, close: rows.at(-1).c };
}

// "подтверждён" only from exact Ironflow open−close of longs; the free aggressor delta
// (buys−sells) gives only "вероятный". The high is reported separately, never inferred.
export function exitVerdictKind(flow, cfg) {
  if (!flow) return 'nodata';
  const exact = flow.mode === 'exact';
  if (!exact && !flow.complete) return 'incomplete'; // no "вероятный" from a partial window
  const net = exact ? flow.total : flow.delta;
  if (net <= -cfg.exitNeutralZec) return exact ? 'exit' : 'exit_likely';
  if (net >= cfg.exitNeutralZec) return exact ? 'cont' : 'cont_likely';
  return 'neutral';
}

const VERDICT_TEXT = {
  exit: '🔴 выход из лонгов подтверждён: тейкеры закрывают лонги',
  exit_likely: '🟠 вероятный выход (перевес продаж, не подтверждено исполнениями)',
  cont: '🟢 продолжение: лонги добирают после стопов шортов',
  cont_likely: '🟡 вероятное продолжение (перевес покупок, не подтверждено исполнениями)',
  neutral: '⚪ нейтрально: выход не подтверждён',
  nodata: '⚪ не подтверждено: нет данных тейкеров',
  incomplete: '⚪ не подтверждено: неполное окно тейкеров',
};
const highNote = (hi) => (hi ? (hi.renewed ? 'максимум обновлён' : 'максимум пока не обновлён') : 'максимум: нет данных');

export function formatExitVerdict(w, ctx) {
  const { cfg, flow, hi, priceNow, nowMs, credits, lateMin = 0 } = ctx;
  const kind = exitVerdictKind(flow, cfg);
  const shift = priceNow ? ((priceNow - w.breachPx) / w.breachPx) * 100 : 0;
  const tk = flow ? formatTakerFlow(flow, cfg, 'short') : null;
  const human = [`Итог: ${VERDICT_TEXT[kind]}`,
    `ZEC · итог окна после веера шортов ${fmtBkk(w.breachMs).slice(0, 5)}–${fmtBkk(w.untilMs).slice(0, 5)}`,
    `Цена: ${w.breachPx.toFixed(2)}$ → ${priceNow ? `${priceNow.toFixed(2)}$ (${fmtPct(shift)})` : 'сейчас нет данных'} · ${highNote(hi)}`];
  if (tk) human.push(tk.human);
  if (lateMin > 0) human.push(`⏱ Итог пришёл с опозданием на ${Math.round(lateMin)} мин (перезапуск или сбой): тейкеры за конец окна могли не попасть в данные`);
  const stats = [['вердикт', kind], ['окно наблюдения', `${cfg.exitWatchMin} мин`], ['цена пробоя', w.breachPx.toFixed(2)],
    ['цена сейчас', priceNow ? priceNow.toFixed(2) : '—'], ['сдвиг цены', fmtPct(shift)]];
  if (hi) stats.push(['максимум после пробоя', hi.peak.toFixed(2)], [`максимум за последние ${cfg.windowMin} мин`, `${hi.lastHigh.toFixed(2)} (${hi.renewed ? 'обновлён' : 'не обновлён'})`]);
  else stats.push(['максимум', 'нет данных']);
  if (tk) stats.push(...tk.stats);
  if (lateMin > 0) stats.push(['опоздание итога', `${Math.round(lateMin)} мин`]);
  stats.push(['примечание', 'это фьючерсные позиции, не вывод монет с биржи']);
  if (ctx.exRows) stats.push(...ctx.exRows);
  if (flow?.mode === 'exact' && credits?.remaining != null) stats.push(['Ironflow кредиты', fmtCredits(credits)]);
  stats.push(nowRow(nowMs));
  return { kind, text: renderMessage(human, stats) };
}

// Called every tick before the gate. The window is closed only AFTER the verdict is queued in
// state.outbox (see flushOutbox), never before: a failed send, a late first tick after a restart or an
// error while building the text no longer loses it. A late verdict is still sent, marked as late.
// Never throws.
export async function checkExitWatch({ cfg, state, fetchFn, nowMs, tape, log, persist, clock }) {
  const w = state.exitWatch;
  if (!w || nowMs < w.untilMs) return null;
  const lagMin = (nowMs - w.untilMs) / MIN;
  const lateMin = lagMin > cfg.pollIntervalSec / 60 + 1 ? lagMin : 0;
  let v;
  try {
    let hi = null;
    try { hi = watchHighs(await fetchCandles(fetchFn, cfg, nowMs, w.breachMs - MIN), w, cfg); }
    catch (e) { log(`exit watch candles failed: ${e?.message || e}`); }
    const flow = await takerFlow({ fetchFn, cfg, ifs: state.ironflow, tape, kind: 'short', nowMs, toMs: w.untilMs, fills: state.fills, log, anySign: true });
    const ifs = state.ironflow;
    const exRows = await exchangeRows({ fetchFn, cfg, state, nowMs, fromMs: w.breachMs, toMs: w.untilMs, label: 'watch', log });
    v = formatExitVerdict(w, { cfg, flow, hi, priceNow: hi?.close ?? null, nowMs, credits: creditsOf(ifs, nowMs), exRows, lateMin });
  } catch (e) {
    w.errors = (w.errors || 0) + 1;
    log(`exit watch failed (${w.errors}/3): ${e?.message || e}`);
    if (w.errors < 3) return null; // the window stays open, the next tick tries again
    v = { kind: 'nodata', text: renderMessage([`Итог: ⚪ не подтверждено: не удалось собрать данные окна`, `ZEC · итог окна после веера шортов ${fmtBkk(w.breachMs).slice(0, 5)}–${fmtBkk(w.untilMs).slice(0, 5)}`], [['вердикт', 'nodata'], nowRow(nowMs)]) };
  }
  if (state.exitWatch !== w) return null; // an abandoned (timed-out) tick already handled this window
  const id = `verdict:${w.breachMs}`;
  enqueue(state, { id, kind: 'verdict', text: v.text, nowMs, ttlMin: cfg.verdictRetryMin, breachMs: w.breachMs });
  state.exitWatch = null; // closed only now that the message is in the outbox
  if (persist) { try { await persist(); } catch {} }
  const sent = await flushOutbox({ cfg, state, fetchFn, nowMs, log, persist, clock });
  return { ...v, tg: sent.get(id) || { ok: false, sent: false, status: 'queued' } };
}

// ---------- exchange flows (ShieldedScan) ----------
const HOUR = 60 * MIN;
const utcDay = (ms) => new Date(ms).toISOString().slice(0, 10);

// Retry-After: seconds or an HTTP date; missing/invalid -> 60 s.
function retryAfterMs(v, nowMs) {
  const sec = Number(v);
  if (v != null && v !== '' && Number.isFinite(sec) && sec >= 0) return sec * 1000;
  const at = Date.parse(v ?? '');
  return Number.isFinite(at) && at > nowMs ? at - nowMs : MIN;
}

// Compact fingerprint of a labelled address set: 8 hex of sha256 over the sorted list.
export const addrPrint = (list) => createHash('sha256').update([...list].sort().join('\n')).digest('hex').slice(0, 8);

// The one snapshot function: every EXCHANGE_SNAPSHOT_MIN after a stored snapshot (force: due now,
// e.g. for an alert), labels+blocks in the same collection, at most once per tick, never before
// blockedUntil (429). A repeated height (CDN cache or stalled index) does not start a 5-min wait,
// so the next tick retries. Requests send Cache-Control: no-cache (the API rejects unknown query
// params, so a cache-buster cannot be used). GET /v1/labels/exchanges -> balances of each
// exchange's labelled transparent addresses at the source's newest block (closing.height), with
// the address lists (addresses=true, same request) kept as one fingerprint per exchange; for a
// new height one GET /v1/blocks/{height} -> its timestamp (cached by height in src). The snapshot's
// t is that block time; a block older than EXCHANGE_MAX_LAG_MIN at fetch time, or without a known
// time, is not stored. Never throws.
export async function exchangeSnapshot({ fetchFn, cfg, state, nowMs, force = false, log = console.log }) {
  const ex = state.exchanges;
  if (nowMs < (ex.blockedUntil || 0) || ex.lastAttemptMs === nowMs) return;
  if (!force && nowMs - (ex.lastFetchMs || 0) < cfg.exchangeSnapshotMin * MIN - 5_000) return;
  ex.lastAttemptMs = nowMs; // same-tick guard only; the 5-min step advances only when a snapshot is stored
  const get = async (path) => {
    const r = await fetchFn(`${SHIELDEDSCAN_URL}${path}`, { headers: { accept: 'application/json', 'user-agent': USER_AGENT, 'cache-control': 'no-cache', pragma: 'no-cache' }, signal: AbortSignal.timeout(5_000) });
    if (r.status === 429) ex.blockedUntil = nowMs + retryAfterMs(r.headers?.get?.('retry-after'), nowMs);
    if (!r.ok) throw new Error(`HTTP ${r.status}${r.status === 429 ? `, next try ${fmtBkk(ex.blockedUntil)}` : ''}`);
    return r.json();
  };
  try {
    const j = await get(`/labels/exchanges?${new URLSearchParams({ from: utcDay(nowMs - 24 * HOUR), to: utcDay(nowMs + 24 * HOUR), interval: 'day', addresses: 'true' })}`);
    const pt = j?.data?.points?.at(-1);
    const h = pt?.closing?.height;
    if (!Number.isInteger(h) || !Array.isArray(j.exchanges) || !Array.isArray(j.addresses)) throw new Error('unexpected answer');
    const lists = {};
    for (const a of j.addresses) if (a?.exchange && typeof a.address === 'string') (lists[a.exchange] ||= []).push(a.address);
    const x = {};
    for (const e of j.exchanges) {
      if (!e?.id || !Number.isInteger(e.addresses) || e.addresses === 0) continue; // a venue without labelled addresses has nothing to track and must not break the others
      if ((lists[e.id]?.length ?? 0) !== e.addresses) throw new Error(`address list of ${e.id} incomplete`);
      const z = pt.exchanges?.[e.id]?.zat;
      x[e.id] = [Number.isSafeInteger(z) ? z : null, addrPrint(lists[e.id])]; // null = API "unmeasured", never 0
      ex.names[e.id] = e.name || e.id;
    }
    if (!Object.values(x).some((v) => v[0] != null)) throw new Error('no balances');
    if (ex.src?.h !== h) ex.src = { h, t: ex.snaps.find((s) => s.h === h)?.t ?? null, seenMs: nowMs };
    ex.src.seenMs = nowMs;
    if (h <= (ex.snaps.at(-1)?.h ?? -1)) return; // same height (CDN cache or stalled index): retry next tick, do not start a 5-min wait
    if (ex.src.t == null) {
      const b = await get(`/blocks/${h}`);
      if (b?.height !== h || !Number.isFinite(b.timestamp)) throw new Error(`block ${h}: no timestamp`);
      ex.src.t = b.timestamp * 1000;
    }
    if (nowMs - ex.src.t > cfg.exchangeMaxLagMin * MIN) throw new Error(`source block ${h} is ${Math.round((nowMs - ex.src.t) / MIN)} min old`);
    ex.snaps = ex.snaps.filter((s) => s.t >= nowMs - 24 * HOUR - 3 * cfg.exchangeSnapshotMin * MIN && s.t < ex.src.t);
    ex.snaps.push({ t: ex.src.t, h, x });
    ex.lastFetchMs = nowMs; // 5-min step from a stored snapshot, not from a cached repeat
  } catch (e) {
    ex.lastFetchMs = nowMs; // failed attempt: wait the step, do not hammer; 429 uses blockedUntil
    log(`exchange snapshot failed: ${e?.message || e}`);
  }
}

// The one flow function: window [toMs − wantMs, toMs]; wantMs = toMs − fromMs, for a fan alert
// (clamp) limited to 1 h .. 24 h (24 h when fromMs is unknown); the verdict passes the exact watch.
// Delta = last snapshot inside the window minus the first one inside (by block time), so nothing
// before the start or after the end counts. Coverage: an edge is "not covered" when the nearest
// snapshot inside is more than tolMs away; two neighbouring snapshots more than tolMs apart are a
// gap. Exchanges with a changed labelled-address set, missing in one snapshot, or without a
// balance are left out; nothing left -> nodata.
export function exchangeFlow(snaps, fromMs, toMs, tolMs, clamp = true) {
  const sinceMs = fromMs == null ? Infinity : toMs - fromMs;
  const wantMs = clamp ? Math.min(24 * HOUR, Math.max(HOUR, sinceMs)) : sinceMs;
  const reason = sinceMs > 24 * HOUR ? 'max' : sinceMs < HOUR ? 'min' : 'fan';
  const inside = snaps.filter((s) => s.t >= toMs - wantMs && s.t <= toMs);
  if (inside.length < 2) return { nodata: 'нет снимков в окне' };
  const first = inside[0], last = inside.at(-1);
  const deltas = [], changed = [], unmeasured = [];
  for (const id of new Set([...Object.keys(first.x), ...Object.keys(last.x)])) {
    const a = first.x[id], b = last.x[id];
    if (!a || !b || a[1] !== b[1]) changed.push(id);
    else if (a[0] == null || b[0] == null) unmeasured.push(id);
    else deltas.push({ id, d: (b[0] - a[0]) / 1e8 });
  }
  if (!deltas.length) return { nodata: changed.length ? 'сменился набор адресов' : 'нет балансов' };
  const net = deltas.reduce((sum, e) => sum + e.d, 0);
  const top = deltas.filter((e) => Math.abs(e.d) >= 0.5).sort((p, q) => Math.abs(q.d) - Math.abs(p.d));
  const rest = net - top.reduce((sum, e) => sum + e.d, 0);
  const gaps = inside.slice(1).map((s, i) => [inside[i].t, s.t]).filter(([a, b]) => b - a > tolMs);
  return { wantMs, reason, net, top, changed, unmeasured, fromT: first.t, toT: last.t, gaps,
    rest, startGap: first.t - (toMs - wantMs) > tolMs, endGap: toMs - last.t > tolMs };
}

const fmtDur = (ms) => { const m = Math.round(ms / MIN), h = Math.floor(m / 60); return h ? `${h} ч${m % 60 ? ` ${m % 60} мин` : ''}` : `${m} мин`; };
const names = (ids, n) => ids.map((id) => n[id] || id).join(', ');
const hhmm = (ms) => fmtBkk(ms).slice(0, 5);
const EX_HEAD = 'изменение балансов размеченных адресов';

// Stats rows of the balance change. label: 'fan' for a fan alert, 'watch' for the exit verdict;
// note: source state for an alert ("отстаёт на N мин" / "время блока источника неизвестно"). Block times are UTC+7.
export function formatExchangeFlow(f, n, label, note = '') {
  const rows = [];
  if (f.nodata) rows.push([EX_HEAD, `нет данных (${f.nodata})`]);
  else {
    const dur = fmtDur(f.wantMs);
    rows.push([EX_HEAD, `${Math.round(f.net) === 0 ? 'нетто 0 ZEC' : `нетто ${fmtZec(f.net)} ZEC`} (transparent)`]);
    const listed = f.top.map((e) => `${n[e.id] || e.id} ${fmtZec(e.d)}`);
    if (Math.abs(f.rest) >= 0.05) listed.push(`прочие ${fmtZec(f.rest)}`);
    if (listed.length) rows.push(['балансы по биржам', listed.join(', ')]);
    rows.push(['балансы окно', label === 'watch' ? `окно наблюдения (${dur})`
      : f.reason === 'fan' ? `с прошлого веера (${dur})`
      : f.reason === 'min' ? `${dur} (прошлый веер был меньше часа назад)`
      : `${dur} (веера не было 24 ч или он неизвестен)`]);
    rows.push(['балансы блоки', `${hhmm(f.fromT)}–${hhmm(f.toT)}`]);
    const edges = f.startGap && f.endGap ? 'начало и конец окна не покрыты' : f.startGap ? 'начало окна не покрыто' : f.endGap ? 'конец окна не покрыт' : '';
    const gapTxt = (a, b) => `пропуск ${Math.round((b - a) / MIN)} мин (${hhmm(a)}–${hhmm(b)})`;
    const cover = [edges];
    if (f.gaps.length > 3) {
      const tot = f.gaps.reduce((s, [a, b]) => s + (b - a), 0);
      const [a, b] = f.gaps.reduce((m, g) => g[1] - g[0] > m[1] - m[0] ? g : m);
      cover.push(`пропуски: ${f.gaps.length}, всего ${fmtDur(tot)}, крупнейший ${Math.round((b - a) / MIN)} мин (${hhmm(a)}–${hhmm(b)})`);
    } else {
      cover.push(...f.gaps.map(([a, b]) => gapTxt(a, b)));
    }
    rows.push(['балансы покрытие', cover.filter(Boolean).join('; ') || 'полное']);
    const ex = [];
    if (f.changed.length) ex.push(`${names(f.changed, n)}: сменился набор адресов`);
    if (f.unmeasured.length) ex.push(`${names(f.unmeasured, n)}: нет баланса`);
    if (ex.length) rows.push(['балансы исключены', ex.join('; ')]);
  }
  if (note) rows.push(['балансы источник', note]);
  return rows;
}

// Rows for an alert (toMs = now: may take this tick's snapshot; says when the source lags) or the
// verdict (exact watch, no request, later data never used); null when switched off.
async function exchangeRows({ fetchFn, cfg, state, nowMs, fromMs, toMs, label, log }) {
  if (!cfg.exchangeFlows) return null;
  const live = toMs >= nowMs;
  if (live) await exchangeSnapshot({ fetchFn, cfg, state, nowMs, force: true, log });
  const src = state.exchanges.src;
  const note = !live || !src ? ''
    : src.t == null ? 'время блока источника неизвестно'
    : src.seenMs - src.t > cfg.exchangeMaxLagMin * MIN ? `отстаёт на ${Math.round((src.seenMs - src.t) / MIN)} мин` : '';
  // Coverage tolerance = step + 3 min = 8 min. Snapshot t is the block time, not the fetch time:
  // a 5-min fetch step plus two blocks (~75 s each) and tick drift stay inside 8 min; a missed
  // cycle (~10 min, as when a CDN-cached height used to eat the next slot) still shows. The older
  // step+2=7 min was just below a two-block swing. Edges use the same tolerance (20 min was too loose).
  const tolMs = (cfg.exchangeSnapshotMin + 3) * MIN;
  const f = exchangeFlow(state.exchanges.snaps, fromMs, toMs, tolMs, label !== 'watch');
  return formatExchangeFlow(f, state.exchanges.names, label, note);
}

// ---------- network ----------
const ironflowAuth = (cfg) => (cfg.ironflowKey ? { authorization: `Bearer ${cfg.ironflowKey}` } : {});

async function postJson(fetchFn, url, body, timeoutMs, extraHeaders = {}) {
  const r = await fetchFn(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'user-agent': USER_AGENT, ...extraHeaders },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(timeoutMs),
  });
  if (!r.ok) throw new Error(`HTTP ${r.status} ${url}`);
  return r.json();
}

export async function fetchCandles(fetchFn, cfg, nowMs, fromMs = nowMs - (cfg.windowMin + cfg.gateHoldMin + 1) * MIN) {
  return postJson(fetchFn, HL_URL, {
    type: 'candleSnapshot',
    req: { coin: cfg.coin, interval: '1m', startTime: fromMs, endTime: nowMs },
  }, 10_000);
}

// Returns {ok, rows, credits, headers, pages (served, 1 credit each), truncated, next, noCursor, status}.
// truncated: the list goes on past what we read. next: where to resume it, {fromMs, toMs, cursor|null},
// or null when it cannot be resumed. Without a next_cursor (has_more=true, noCursor) it resumes by time:
// the API orders by timestamp ascending (default order=asc, which we do not override), so the rows read
// are the oldest and the last one is the frontier; that order is checked on the rows themselves and
// never assumed. One ms back, because the API does not say whether `from` is inclusive; mergeFills
// drops the repeats. No progress or unproven order -> no next (the move stays unchecked).
// opts: {fromMs, toMs, cursor, maxPages}. Never throws.
export async function fetchIronflow(fetchFn, cfg, nowMs, opts = {}) {
  const toMs = Number.isFinite(opts.toMs) ? opts.toMs : nowMs;
  const fromMs = Number.isFinite(opts.fromMs) ? opts.fromMs : toMs - cfg.lookbackMin * MIN;
  const maxPages = Math.max(1, Number.isFinite(opts.maxPages) ? opts.maxPages : cfg.maxPages);
  const headers = { accept: 'application/json', 'user-agent': USER_AGENT, ...ironflowAuth(cfg) };
  const rows = [];
  let cursor = opts.cursor || null;
  let noCursor = false;
  let credits = null;
  let last = null;
  let pages = 0;
  const resume = () => {
    if (cursor) return { fromMs, toMs, cursor };
    if (!noCursor) return null;
    const ts = rows.map((r) => Number(r.timestamp));
    const asc = ts.length > 0 && ts.every((t, i) => Number.isFinite(t) && (i === 0 || t >= ts[i - 1]));
    const from = asc ? ts[ts.length - 1] - 1 : NaN;
    return from > fromMs && from < toMs ? { fromMs: from, toMs, cursor: null } : null;
  };
  const done = (extra) => ({ rows, credits, headers: last, pages, truncated: !!cursor || noCursor, next: resume(), noCursor, ...extra });
  try {
    for (let page = 0; page < maxPages; page++) {
      const q = new URLSearchParams({ market: cfg.market, from: String(fromMs), to: String(toMs), limit: '1000' });
      if (cursor) q.set('cursor', cursor);
      const r = await fetchFn(`${IRONFLOW_URL}?${q}`, { headers, signal: AbortSignal.timeout(15_000) });
      last = r.headers;
      if (r.status === 429) {
        const ra = Number(r.headers?.get?.('retry-after'));
        return done({ ok: false, status: 429, retryAfterSec: Number.isFinite(ra) && ra > 0 ? ra : null });
      }
      if (!r.ok) return done({ ok: false, status: r.status });
      const j = await r.json();
      pages++;
      if (Array.isArray(j.data)) rows.push(...j.data);
      if (j.credits) credits = j.credits;
      cursor = j.pagination?.has_more ? j.pagination.next_cursor || null : null;
      noCursor = !!j.pagination?.has_more && !cursor;
      if (!cursor) break;
    }
    return done({ ok: true, status: 200 });
  } catch (e) {
    return done({ ok: false, status: 0, error: String(e?.message || e) });
  }
}

// One poll's reads, newest first: the fresh interval since the tail (or the lookback when there is
// none), then leftover pages on the unfinished tail. Rows of both go to the caller to merge.
// `fresh` false = no new movement, the whole budget goes to the tail. Returns the merged answer plus
//   more: the one tail to keep (the newest cut wins; an older unread tail is given up),
//   okMs: full coverage after this poll. It grows only contiguously (a fully read window moves it to
//   its end only if the window starts at or before okMs, or already before the lookback) and never
//   passes the start of a window given up unread: it drops to it, so moves after it stay unchecked
//   until a complete read of the lookback covers them again or they leave it.
export async function pollIronflow({ fetchFn, cfg, ifs, nowMs, budget, fresh = true, fromMs, log = console.log }) {
  const tail = ironflowMore(ifs, nowMs, cfg);
  const reads = [];
  const read = async (opts) => {
    const r = await fetchIronflow(fetchFn, cfg, nowMs, opts);
    if (r.noCursor) log(`::warning title=Ironflow list cut::has_more=true without next_cursor, ${r.next ? 'continuing by time from the last row' : 'order or progress not proven, window left unchecked'}`);
    reads.push(r);
    return r;
  };
  const f = fresh || !tail ? await read({ fromMs: tail ? tail.freshMs : fromMs, toMs: nowMs, maxPages: budget }) : null;
  const left = budget - (f?.pages || 0);
  const t = tail && left >= 1 && (!f || (f.ok && !f.truncated)) ? await read({ fromMs: tail.fromMs, toMs: tail.toMs, cursor: tail.cursor, maxPages: left }) : null;
  const lo = tail ? Math.min(tail.fromMs, tail.freshMs) : fromMs;
  let more = null;
  let lostFrom = Infinity; // start of the oldest window given up unread
  if (f?.truncated) {
    more = f.next ? { ...f.next, freshMs: nowMs } : null;
    if (tail) { lostFrom = tail.fromMs; log('Ironflow: older unfinished sample given up for the newer one'); }
    if (!f.next) lostFrom = Math.min(lostFrom, tail ? tail.freshMs : lo);
  } else if (tail) {
    const freshMs = f?.ok ? nowMs : tail.freshMs;
    if (t?.truncated) { more = t.next ? { ...t.next, freshMs } : null; if (!t.next) lostFrom = tail.fromMs; }
    else if (!t?.ok) more = { ...tail, freshMs }; // not read (no pages left, or a failed start): still unfinished
  }
  const bad = reads.find((r) => !r.ok);
  let okMs = ifs.okMs || 0;
  // contiguous only: the read part starts at or before okMs, or at the start of this poll's window
  // (which is okMs, or the cap: older unread time is then given up), or nothing was read yet
  const reach = (startMs, toMs) => { if (!okMs || startMs <= okMs || startMs <= lo) okMs = Math.max(okMs, toMs); };
  if (t?.ok && !t.truncated) reach(tail.fromMs, tail.freshMs); // the tail is older: first
  if (f?.ok && !f.truncated) reach(tail ? tail.freshMs : lo, nowMs);
  okMs = Math.min(okMs, lostFrom);
  return {
    ok: !bad, status: bad ? bad.status : 200, retryAfterSec: bad?.retryAfterSec ?? null, error: bad?.error,
    rows: reads.flatMap((r) => r.rows), pages: reads.reduce((n, r) => n + r.pages, 0),
    credits: reads.map((r) => r.credits).filter(Boolean).at(-1) ?? null, headers: reads.at(-1)?.headers ?? null,
    truncated: !!more || lostFrom < Infinity, more, okMs,
  };
}

// ---------- Telegram delivery ----------
// Delivery outcome (status):
//  'sent'    = Telegram answered 2xx with a COMPLETE JSON body, ok === true and result.message_id;
//  'failed'  = PROVEN not delivered: HTTP 4xx (incl. 429), or the request could not have left this
//              machine because the connection was never established (DNS/connect/TLS error or
//              timeout BEFORE the socket was ready: no application byte is written before that);
//  'unknown' = everything else: any error/timeout after the socket became ready (the request may be
//              fully or partly written; "finish" proves nothing about what Telegram received),
//              HTTP 5xx / 1xx / 3xx, a 2xx with a cut-off, unreadable or ok/message_id-less body;
//  'skipped' = dry run / no secrets. ok/sent are kept for callers that only need a boolean.
//
// Production path: node:https with observed stages. The fetch path (a substituted fetchFn: tests)
// classifies by the error's cause chain and is conservative: anything not provably pre-connect is 'unknown'.
const NATIVE_FETCH = globalThis.fetch;
const NOT_SENT_CODES = new Set(['ENOTFOUND', 'EAI_AGAIN', 'ECONNREFUSED', 'ENETUNREACH', 'EHOSTUNREACH', 'UND_ERR_CONNECT_TIMEOUT']);
const TG_CONNECT_TIMEOUT_MS = 8_000; // DNS + TCP + TLS handshake; failing here = nothing was written = not sent
const TG_RESPONSE_TIMEOUT_MS = 20_000; // from "socket ready" until the answer is complete; failing here = unknown
export const DUP_MARK = '⚠️ повтор: возможен дубль (исход предыдущей отправки неизвестен)';

// POST with stage tracking. Resolves {status, text, complete} once Telegram answered (complete =
// the whole body arrived); rejects with an error carrying .stage = 'connect' (socket not ready: no
// request byte can have been sent) | 'response' (socket ready: the request may have been written).
export function httpPost(url, body, { connectMs = TG_CONNECT_TIMEOUT_MS, responseMs = TG_RESPONSE_TIMEOUT_MS } = {}) {
  return new Promise((resolve, reject) => {
    let done = false;
    let ready = false;
    let res = null;
    let timer = null;
    let req = null;
    const chunks = [];
    let size = 0;
    const settle = (fn, v) => { if (done) return; done = true; clearTimeout(timer); fn(v); };
    const answered = () => settle(resolve, { status: res.statusCode, text: Buffer.concat(chunks).toString('utf8'), complete: !!res.complete && !res.aborted });
    const fail = (err) => { err.stage = ready ? 'response' : 'connect'; settle(reject, err); };
    const arm = (ms, label) => {
      clearTimeout(timer);
      timer = setTimeout(() => {
        if (res) return answered(); // headers arrived, body stalled: complete = false
        const err = new Error(`${label} timeout ${ms} ms`);
        err.code = ready ? 'TG_RESPONSE_TIMEOUT' : 'TG_CONNECT_TIMEOUT';
        fail(err);
        req?.destroy();
      }, ms);
    };
    try {
      const u = new URL(url);
      const tls = u.protocol !== 'http:';
      const payload = Buffer.from(body);
      req = (tls ? https : http).request({
        hostname: u.hostname, port: u.port || undefined, path: u.pathname + u.search, method: 'POST',
        agent: false, // one fresh connection: a reused stale keep-alive socket would blur the stages
        headers: { 'content-type': 'application/json', 'content-length': payload.length, 'user-agent': USER_AGENT },
      }, (r) => {
        res = r;
        r.on('data', (c) => { size += c.length; if (size <= 65_536) chunks.push(c); });
        r.on('end', answered);
        r.on('aborted', answered);
        r.on('close', answered);
        r.on('error', answered);
      });
      // TLS: nothing but the handshake crosses the wire before 'secureConnect'.
      const onReady = () => { ready = true; if (!done) arm(responseMs, 'response'); };
      req.on('socket', (sock) => sock.once(tls ? 'secureConnect' : 'connect', onReady));
      req.on('error', fail);
      arm(connectMs, 'connect');
      req.end(payload);
    } catch (e) { fail(e); }
  });
}

// Every leaf error of a fetch failure (cause chain, AggregateError.errors[]) is a pre-connect failure.
function neverConnected(e, depth = 0) {
  if (!e || depth > 4) return false;
  if (Array.isArray(e.errors) && e.errors.length) return e.errors.every((x) => neverConnected(x, depth + 1));
  if (NOT_SENT_CODES.has(e.code) || e.syscall === 'connect' || e.syscall === 'getaddrinfo') return true;
  return e.cause ? neverConnected(e.cause, depth + 1) : false;
}
const errCode = (e) => e?.cause?.code || e?.code || e?.cause?.errors?.[0]?.code || e?.errors?.[0]?.code;

export async function sendTelegram(fetchFn, cfg, text, log = console.log) {
  if (cfg.dryRun || !cfg.tgToken || !cfg.tgChatId) {
    log(`[telegram:${cfg.dryRun ? 'dry-run' : 'no-secrets'}]\n${text}`);
    return { ok: true, sent: false, status: 'skipped' };
  }
  const redact = (v) => String(v).split(cfg.tgToken).join('***');
  const url = `${cfg.tgApiUrl || 'https://api.telegram.org'}/bot${cfg.tgToken}/sendMessage`;
  const body = JSON.stringify({ chat_id: cfg.tgChatId, text, parse_mode: 'HTML', disable_web_page_preview: true });
  try {
    let httpStatus; let j = null; let complete = true;
    if (fetchFn === NATIVE_FETCH) {
      const r = await httpPost(url, body, { connectMs: cfg.tgConnectTimeoutMs, responseMs: cfg.tgResponseTimeoutMs });
      httpStatus = r.status; complete = r.complete;
      try { j = JSON.parse(r.text); } catch {}
    } else {
      const r = await fetchFn(url, { method: 'POST', headers: { 'content-type': 'application/json' }, body, signal: AbortSignal.timeout(TG_CONNECT_TIMEOUT_MS + TG_RESPONSE_TIMEOUT_MS) });
      httpStatus = r.status;
      try { j = await r.json(); } catch { complete = false; }
    }
    if (httpStatus >= 200 && httpStatus < 300) {
      const mid = j?.result?.message_id;
      if (complete && j?.ok === true && mid != null) return { ok: true, sent: true, status: 'sent', messageId: mid };
      log(`telegram HTTP ${httpStatus}: reply ${complete ? 'has no ok/message_id' : 'cut off or unreadable'} (outcome unknown)`);
      return { ok: false, sent: false, status: 'unknown', httpStatus, error: 'reply not confirmed' };
    }
    const failed = httpStatus >= 400 && httpStatus < 500; // Telegram rejected the request
    log(`telegram HTTP ${httpStatus}${j?.description ? `: ${redact(j.description)}` : ''}${failed ? '' : ' (outcome unknown)'}`);
    return { ok: false, sent: false, status: failed ? 'failed' : 'unknown', httpStatus, retryAfterSec: Number(j?.parameters?.retry_after) || null };
  } catch (e) {
    const code = errCode(e);
    const notSent = e?.stage ? e.stage === 'connect' : neverConnected(e);
    const stage = e?.stage || (notSent ? 'connect' : 'unknown');
    log(`telegram error: ${redact(e?.message || e)}${code ? ` (${code})` : ''} [stage: ${stage}, ${notSent ? 'not sent, will retry' : 'outcome unknown'}]`);
    return { ok: false, sent: false, status: notSent ? 'failed' : 'unknown', stage, error: redact(e?.message || e) };
  }
}

// ---------- outbox ----------
// A message lives in state.outbox until Telegram confirms it, so a failed send, a killed run or a
// restart (state is carried by the Actions cache) cannot lose it. Before each request the entry is
// marked 'sending' and the state is saved; if that save fails the request is NOT made.
//
// Rules, per message id:
//  - ttl: checked before EVERY request. An expired message is not sent: it is dropped and shown once
//    in the next alert ("просрочен"). SEND_EXPIRED=true sends it anyway, marked "протух".
//  - long-fan freshness (MAX_AGE_MIN, default 8): re-checked from breachMs before every send. If the
//    age is past the limit and SEND_STALE=false, the alert is dropped ("устарел") and shown once in
//    the next alert. SEND_STALE=true sends it marked "протух" (this is independent of the 60 s late
//    line). Short fans and the exit verdict are not subject to this limit. First detection already
//    uses the same SEND_STALE rule and does not enqueue a stale long fan when the flag is off.
//  - 'failed' (provably not delivered): retried with backoff until delivered, out of attempts or ttl.
//  - 'unknown' (request may have gone out): an ALERT is not resent (it goes stale fast, and the
//    request probably arrived): dropped, shown once in the next alert. The exit VERDICT gets ONE
//    resend marked DUP_MARK (losing it is worse than a duplicate); a second unknown ends it.
//    Telegram has no idempotency key: a duplicate is possible exactly there.
//  - a run killed mid-send leaves 'sending': same rules as 'unknown'.
//  - a late send gets a first line saying how late it is; the stored text stays clean.
//  - a delivered message leaves no trace; state.doneIds stops the same id from being queued again.
const RUN_ID = randomUUID();
const OUTBOX_MAX_ATTEMPTS = 8;
const UNKNOWN_RETRY_DELAY_MS = 20_000;
const SAVE_RETRY_DELAY_MS = 30_000;
const SAVE_FAIL_WARN_AT = 8;
const LATE_NOTE_MIN_MS = 60_000;
const RESEND_ON_UNKNOWN = new Set(['verdict']);
const DONE_IDS_MAX = 200;

const isDone = (state, id) => (state.doneIds || []).some((d) => d.id === id);
function markDone(state, id, nowMs) {
  state.doneIds = [...(state.doneIds || []).filter((d) => d.id !== id), { id, atMs: nowMs }].slice(-DONE_IDS_MAX);
}

// The message is finished without confirmed delivery: drop it, report once, and give back the
// "undelivered earlier" lines it was carrying (they were never shown).
function settleUndelivered(state, e, why, nowMs, log, title) {
  state.outbox = state.outbox.filter((x) => x !== e);
  markDone(state, e.id, nowMs);
  const seen = new Set();
  state.unconfirmed = [...(state.unconfirmed || []), ...(e.carried || []), { id: e.id, kind: e.kind, atMs: nowMs, why }]
    .filter((u) => (seen.has(u.id) ? false : seen.add(u.id))).slice(-5);
  log(`::warning title=${title}::${e.kind} ${e.id}: ${why}`);
}

export function enqueue(state, { id, kind, text, nowMs, ttlMin, carried = [], breachMs = null, side = null }) {
  if (state.outbox.some((e) => e.id === id) || isDone(state, id)) return null;
  const e = { id, kind, text, createdMs: nowMs, breachMs, side, expireMs: nowMs + ttlMin * MIN, attempts: 0, nextTryMs: nowMs, status: 'queued', unknowns: 0, dup: false };
  if (carried.length) e.carried = carried;
  state.outbox.push(e);
  return e;
}

// Long-fan freshness (MAX_AGE_MIN, default 8) is re-checked from breachMs on every outbox send.
// Short fans and the exit verdict have their own ttl and are not subject to this limit.
function alertSide(e) {
  if (e.side === 'long' || e.side === 'short') return e.side;
  return (String(e.id || '').match(/^alert:(long|short):/) || [])[1] || null;
}
// id is `alert:${side}:${ep.breachMs}` (see enqueue in runTick): the numeric tail is the breach
// time, not the formation time. A cached entry from before this patch may lack breachMs; recover
// it from the id. `verdict:${breachMs}` is also a timestamp, but long-fan freshness does not
// apply to verdicts — only TTL. An unparseable id has no breach time: createdMs would only be a
// lower bound on age, and we do not use it to block.
function breachOf(e) {
  if (Number.isFinite(e.breachMs)) return e.breachMs;
  const m = String(e.id || '').match(/^alert:(?:long|short):(\d+)$/);
  if (!m) return null;
  const ts = Number(m[1]);
  return Number.isFinite(ts) ? ts : null;
}
function ageMinOf(e, nowMs) {
  const b = breachOf(e);
  return b != null ? (nowMs - b) / MIN : null;
}
function isStaleLongAlert(e, nowMs, cfg) {
  if (e.kind !== 'alert' || alertSide(e) !== 'long') return false;
  const age = ageMinOf(e, nowMs);
  return age != null && age > cfg.maxAgeMin;
}
function staleLongWhy(e, nowMs, cfg) {
  return `устарел: прошло ${ageMinOf(e, nowMs).toFixed(1)} мин с пробоя (свежесть ≤ ${cfg.maxAgeMin} мин)`;
}

// First lines of a message that is sent late / again / after its ttl. The stored text is not touched.
function sendPrefix(e, nowMs, cfg) {
  const lines = [];
  if (e.dup) lines.push(DUP_MARK);
  if (nowMs >= e.expireMs) lines.push(`⌛ протух: отправка позже срока (${Math.round((e.expireMs - e.createdMs) / MIN)} мин), данные ниже устарели`);
  if (isStaleLongAlert(e, nowMs, cfg)) {
    lines.push(`⌛ протух: свежесть ≤ ${cfg.maxAgeMin} мин нарушена, прошло ${ageMinOf(e, nowMs).toFixed(1)} мин с пробоя`);
  }
  const delay = nowMs - e.createdMs;
  if (delay >= LATE_NOTE_MIN_MS) {
    const age = ageMinOf(e, nowMs);
    const sinceBreach = age != null ? `: с пробоя прошло ${age.toFixed(1)} мин;` : ':';
    lines.push(`⏱ запоздал на ${Math.round(delay / MIN)} мин (сформирован ${fmtBkk(e.createdMs).slice(0, 5)})${sinceBreach} «прошло» и «цена сейчас» ниже — на момент формирования`);
  }
  return lines;
}

// prefix + text within the Telegram limit: stats rows (never the head) are cut from the end.
function withPrefix(lines, text, limit = TG_LIMIT) {
  if (!lines.length) return text;
  const pre = `${lines.join('\n')}\n`;
  if (pre.length + text.length <= limit) return pre + text;
  const m = text.match(/^([\s\S]*?<blockquote expandable>)([\s\S]*)(<\/blockquote>)$/);
  if (!m) return (pre + text).slice(0, limit - 1).replace(/&[a-z]*$/, '') + '…';
  const rows = m[2].split('\n');
  let n = rows.length;
  const build = () => pre + m[1] + [...rows.slice(0, n), `урезано: ${rows.length - n} строк`].join('\n') + m[3];
  while (n > 0 && build().length > limit) n--;
  return build();
}

// Tries every due entry once. Returns Map id -> last send result. Never throws.
export async function flushOutbox({ cfg, state, fetchFn, nowMs, log = console.log, persist = async () => {}, clock }) {
  // "is it time to try?" stays on the tick's nowMs. "send or drop?" and the late/stale badges use
  // the clock, default Date.now, sampled AFTER the sending marker is saved. Tests that pass only
  // nowMs (frozen tick time) get clock = () => nowMs so they stay deterministic; production
  // runTick passes Date.now so a slow tick cannot treat a just-staled alert as fresh.
  const at = clock ?? (() => nowMs);
  const results = new Map();
  const drop = (e) => { state.outbox = state.outbox.filter((x) => x !== e); markDone(state, e.id, nowMs); };
  // true = the state is on disk
  const save = async () => { try { await persist(); return true; } catch (err) { log(`state save failed: ${err?.message || err}`); return false; } };
  const ttlMin = (e) => Math.round((e.expireMs - e.createdMs) / MIN);
  const expire = async (e, why, whenMs = nowMs) => { settleUndelivered(state, e, why, whenMs, log, 'Telegram message expired'); await save(); };

  // 'sending' left by another run (restart/cancel): the request may or may not have gone out.
  for (const e of [...state.outbox]) {
    if (e.status !== 'sending' || e.runId === RUN_ID) continue;
    e.unknowns = (e.unknowns || 0) + 1;
    if (!RESEND_ON_UNKNOWN.has(e.kind)) settleUndelivered(state, e, 'отправка прервана (перезапуск/отмена), исход неизвестен, повтор не делаем', nowMs, log, 'Telegram delivery unconfirmed');
    else if (e.unknowns >= 2) settleUndelivered(state, e, 'отправка прервана (перезапуск/отмена) дважды, исход неизвестен, больше не повторяем', nowMs, log, 'Telegram delivery unconfirmed');
    else {
      e.dup = true; e.status = 'queued'; delete e.runId; e.nextTryMs = nowMs;
      log(`::warning title=Telegram send interrupted::${e.kind} ${e.id}: outcome unknown, one marked resend`);
    }
  }

  for (const e of [...state.outbox]) {
    if (e.status === 'sending') continue; // 'sending' of this run = still in flight
    if (nowMs >= e.expireMs && !cfg.sendExpired) { await expire(e, `просрочен: не отправлен за ${ttlMin(e)} мин (TTL), ждал ${Math.round((nowMs - e.createdMs) / MIN)} мин`); continue; }
    // long-fan freshness: drop (or, with SEND_STALE, send marked) even if the retry is not due yet
    if (isStaleLongAlert(e, nowMs, cfg) && !cfg.sendStale) { await expire(e, staleLongWhy(e, nowMs, cfg)); continue; }
    if (nowMs < e.nextTryMs) continue;

    e.status = 'sending'; e.runId = RUN_ID; e.attempts++;
    if (!(await save())) { // no saved marker, no request: a restart could not tell "sent" from "not sent"
      e.status = 'queued'; delete e.runId; e.attempts--;
      e.saveFails = (e.saveFails || 0) + 1;
      e.nextTryMs = nowMs + SAVE_RETRY_DELAY_MS;
      log(`::warning title=Telegram state not saved::${e.kind} ${e.id}: не удалось сохранить состояние (sending), запрос не делаю, повтор ${fmtBkk(e.nextTryMs)}`);
      if (e.saveFails >= SAVE_FAIL_WARN_AT) log(`::warning title=Telegram state not saved::${e.kind} ${e.id}: ${e.saveFails} неудач сохранения подряд, сообщение не отправляется, пока состояние не сохранится`);
      continue;
    }
    delete e.saveFails;

    const t = at(); // current time, after the save: the request may go out later than the tick started
    const rollback = () => { e.status = 'queued'; delete e.runId; e.attempts--; };
    if (t >= e.expireMs && !cfg.sendExpired) {
      rollback();
      await expire(e, `просрочен: не отправлен за ${ttlMin(e)} мин (TTL), ждал ${Math.round((t - e.createdMs) / MIN)} мин`, t);
      continue;
    }
    if (isStaleLongAlert(e, t, cfg) && !cfg.sendStale) {
      rollback();
      await expire(e, staleLongWhy(e, t, cfg), t);
      continue;
    }

    const r = await sendTelegram(fetchFn, cfg, withPrefix(sendPrefix(e, t, cfg), e.text), log);
    results.set(e.id, r);
    const after = at(); // current time AFTER the response: retry_after and delays count from here, not from the tick start
    if (r.status === 'sent' || r.status === 'skipped') drop(e);
    else if (r.status === 'unknown') {
      e.unknowns = (e.unknowns || 0) + 1;
      if (!RESEND_ON_UNKNOWN.has(e.kind)) settleUndelivered(state, e, 'исход неизвестен (запрос отправлен, ответ не получен), повтор не делаем: мог дойти', nowMs, log, 'Telegram delivery unconfirmed');
      else if (e.unknowns >= 2) settleUndelivered(state, e, 'исход неизвестен даже после повтора (мог дойти, мог нет), больше не повторяем', nowMs, log, 'Telegram delivery unconfirmed');
      else {
        e.dup = true; e.status = 'queued'; delete e.runId; e.nextTryMs = after + UNKNOWN_RETRY_DELAY_MS;
        log(`telegram: ${e.kind} ${e.id} outcome unknown, one marked resend ${fmtBkk(e.nextTryMs)}`);
      }
    } else if (e.attempts >= OUTBOX_MAX_ATTEMPTS) {
      settleUndelivered(state, e, e.dup ? 'не доставлено (первая отправка с неизвестным исходом, повторы не прошли)' : 'не доставлено', nowMs, log, 'Telegram message lost');
    } else {
      e.status = 'queued'; delete e.runId;
      e.nextTryMs = after + Math.max((r.retryAfterSec || 0) * 1000, Math.min(e.attempts, 5) * 30_000);
      if (e.nextTryMs >= e.expireMs && !cfg.sendExpired) settleUndelivered(state, e, `просрочен: не доставлено, следующая попытка позже срока (TTL ${ttlMin(e)} мин)`, after, log, 'Telegram message expired');
      else log(`telegram: ${e.kind} ${e.id} not delivered (attempt ${e.attempts}), retry ${fmtBkk(e.nextTryMs)}`);
    }
    await save();
  }
  return results;
}

// ---------- one tick ----------
export async function runTick({ cfg, state, fetchFn = fetch, nowMs, log = console.log, tape = null, persist = async () => {}, clock } = {}) {
  const tickNow = nowMs ?? Date.now();
  // Send-time checks use `clock`, default Date.now in production (main passes it explicitly,
  // because it also passes a frozen nowMs for the rest of the tick). Tests that pass only nowMs
  // keep a frozen clock so fixtures stay deterministic.
  const tickClock = clock ?? (nowMs != null ? () => tickNow : Date.now);
  nowMs = tickNow;

  const out = { gate: null, ironflowCalled: false, ironflow: null, alerts: [], added: 0, verdict: null };
  state.stats.ticks++;
  await flushOutbox({ cfg, state, fetchFn, nowMs, log, persist, clock: tickClock }); // retry what Telegram has not confirmed yet
  if (cfg.exchangeFlows) await exchangeSnapshot({ fetchFn, cfg, state, nowMs, log });
  if (cfg.exitVerdict) out.verdict = await checkExitWatch({ cfg, state, fetchFn, nowMs, tape, log, persist, clock: tickClock });
  await refreshUsage(fetchFn, cfg, state.ironflow, nowMs, log);

  let candles = [];
  try { candles = await fetchCandles(fetchFn, cfg, nowMs); }
  catch (e) { log(`candles failed: ${e?.message || e}`); }

  const gate = shouldTriggerGate(candles, nowMs, cfg, state.ironflow);
  out.gate = gate;

  const ifs = state.ironflow;
  refillIronflow(ifs, cfg, nowMs);
  if (ifs.more && !ironflowMore(ifs, nowMs, cfg)) {
    log('Ironflow: unfinished sample expired (lookback)');
    ifs.more = null;
  }
  const tail = ironflowMore(ifs, nowMs, cfg);
  // the fresh interval goes before an old tail only for movement newer than the last full fresh read:
  // the gate extreme after that frontier, or a >= threshold move in a sliding window of up to
  // WINDOW_MIN closed candles that opened at or after it (an older extreme cannot mask a new move).
  // Otherwise all pages go to the tail.
  const moving = !tail || (gate.open && (gate.moveMs ?? 0) > tail.freshMs)
    || moveSince(candles, nowMs, tail.freshMs, cfg.windowMin) >= cfg.gateMovePct;
  if (!gate.open && tail) {
    gate.open = true;
    gate.reason = 'догрузка выборки';
  }
  out.ironflowDiag = formatIronflowDiag(state, cfg, nowMs);
  if (!gate.open) return out;
  const admit = ironflowAdmit(state, cfg, nowMs);
  if (!admit.ok) {
    gate.reason += ` (${admit.reason})`;
    return out;
  }
  const refreshDiag = () => { out.ironflowDiag = formatIronflowDiag(state, cfg, nowMs); };

  out.ironflowCalled = true;
  state.stats.ironflowCalls++;
  const budget = ironflowPageBudget(cfg, ifs, nowMs);
  // from the end of the last fully read poll (okMs); slack for a late heartbeat, a cycle restart, a retry
  // after the min gap (night gap at night) or a backoff, and one tick
  const capMs = Math.max(cfg.heartbeatIronflowMin, cfg.lookbackMin) * MIN
    + Math.max(cfg.ironflowMinGapSec, cfg.nightMinGapSec, cfg.errorBackoffMin * 60) * 1000 + cfg.pollIntervalSec * 1000;
  const fromMs = Math.max(ifs.okMs || 0, nowMs - capMs);
  spendIronflow(ifs, cfg, nowMs, 1); // the first page, before the call: a timed-out tick cannot reuse it
  ifs.lastCallMs = nowMs;
  if (tail) log('Ironflow: unfinished sample, ' + (moving ? 'fresh interval first' : 'no new movement, continuing it'));
  const res = await pollIronflow({ fetchFn, cfg, ifs, nowMs, budget, fresh: moving, fromMs, log });
  out.ironflow = res;
  if (res.pages > 1) spendIronflow(ifs, cfg, nowMs, res.pages - 1);
  noteCredits(ifs, res.credits, res.headers, nowMs);
  // Covered only up to what is fully read; the one unfinished tail (if any) waits in ifs.more.
  ifs.more = res.more;
  ifs.okMs = res.okMs;
  if (!res.ok) {
    const mins = res.status === 429
      ? Math.max(cfg.rateLimitBackoffMin, (res.retryAfterSec || 0) / 60)
      : cfg.errorBackoffMin;
    ifs.backoffUntilMs = nowMs + mins * MIN;
    ifs.lastError = `HTTP ${res.status}${res.error ? ' ' + res.error : ''}`;
    log(`Ironflow failed (${ifs.lastError}), backoff ${mins} min`);
    if (!res.rows.length) { refreshDiag(); return out; }
  } else {
    ifs.lastError = '';
  }
  const left = creditsLeft(ifs, nowMs);
  if (left != null && left <= cfg.lowCredits) {
    ifs.backoffUntilMs = Math.max(ifs.backoffUntilMs, nowMs + cfg.lowCreditsBackoffMin * MIN);
    log(`Ironflow credits low (${left}), backoff ${cfg.lowCreditsBackoffMin} min`);
  }

  if (res.truncated) log(`Ironflow: truncated sample, ${res.pages} pages, more remain`);
  out.added = mergeFills(state, res.rows, nowMs, cfg.lookbackMin + cfg.episodeCooldownMin + 15);
  const priceNow = gate.priceNow ?? state.fills.at(-1)?.px ?? null;

  const fanBefore = state.lastFanMs; // both fans of one tick measure since the fan before this tick
  for (const side of ['long', 'short']) {
    let ep = state.episodes[side];
    if (ep) {
      extendEpisode(ep, state.fills, side, cfg);
      if (nowMs - ep.lastFillMs > cfg.episodeCooldownMin * MIN) {
        state.lastEpisodeEnd[side] = ep.lastFillMs;
        state.episodes[side] = ep = null;
      } else {
        continue; // same episode, already alerted
      }
    }
    const fan = detectFan(state.fills, side, cfg, state.lastEpisodeEnd[side] || 0);
    if (!fan.triggered) continue;
    ep = {
      side, breachMs: fan.breachMs, breachPx: fan.breachPx, vol: fan.vol, addrs: fan.addrs,
      lastFillMs: fan.firstMs - 1, totalUsd: 0, fills: 0, addrList: [], alertedMs: nowMs,
    };
    extendEpisode(ep, state.fills, side, cfg); // window fills + everything that continues the wave
    state.episodes[side] = ep;
    state.lastFanMs = Math.max(state.lastFanMs ?? 0, ep.breachMs);

    const fr = freshness(ep, priceNow, nowMs, cfg);
    let send = true;
    if (side === 'short' && !cfg.notifyShorts) send = false;
    if (side === 'long' && !fr.fresh && !cfg.sendStale) send = false;
    const flow = send ? await takerFlow({ fetchFn, cfg, ifs, tape, kind: side, nowMs, fills: state.fills, log }) : null;
    const exRows = send ? await exchangeRows({ fetchFn, cfg, state, nowMs, fromMs: fanBefore, toMs: nowMs, label: 'fan', log }) : null;
    const text = formatAlert(side, ep, { priceNow, cfg, credits: creditsOf(ifs, nowMs), nowMs, flow, exRows, unconfirmed: send ? state.unconfirmed : null, liqTruncated: res.truncated ? { pages: res.pages } : null });
    if (send) {
      const id = `alert:${side}:${ep.breachMs}`;
      // the "undelivered earlier" lines now travel inside this alert; if it is lost too they come back
      if (enqueue(state, { id, kind: 'alert', text, nowMs, ttlMin: cfg.alertRetryMin, carried: state.unconfirmed, breachMs: ep.breachMs, side })) state.unconfirmed = [];
      const tg = (await flushOutbox({ cfg, state, fetchFn, nowMs, log, persist, clock: tickClock })).get(id) || { ok: false, sent: false, status: 'queued' };
      state.stats.alerts++;
      out.alerts.push({ side, fresh: fr.fresh, text, tg });
      if (side === 'short' && cfg.exitVerdict) state.exitWatch = { breachMs: ep.breachMs, breachPx: ep.breachPx, untilMs: ep.breachMs + cfg.exitWatchMin * MIN };
    } else {
      log(`[skip ${side}]\n${text}`);
    }
  }
  refreshDiag();
  return out;
}

// ---------- loop ----------
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function withTimeout(p, ms) {
  let t;
  return Promise.race([p, new Promise((_, rej) => { t = setTimeout(() => rej(new Error(`tick timeout ${ms} ms`)), ms); })])
    .finally(() => clearTimeout(t));
}

export async function main(argv = process.argv.slice(2), env = process.env) {
  const cfg = loadConfig(env);
  const once = argv.includes('--once');
  const feed = cfg.takerFlow && !once ? startTape(cfg) : null; // --once has no 5-min history
  const state = await loadState(cfg.statePath);
  const start = Date.now();
  console.log(`zec-scanner start ${fmtBkk(start, true)} (UTC+7) once=${once} dry=${cfg.dryRun} key=${cfg.ironflowKey ? 'yes' : 'no'} tg=${cfg.tgToken && cfg.tgChatId ? 'yes' : 'no'} gate=${cfg.gateMovePct}% gap=${cfg.ironflowMinGapSec}s night=${cfg.nightStart}-${cfg.nightEnd}h/${cfg.nightMinGapSec}s bucket=${cfg.ironflowBurst} reserve=${cfg.ironflowMonthReserve} fallback=${cfg.ironflowDailyBudget}/day`);
  for (let round = 1; ; round++) {
    const now = Date.now();
    try {
      const r = await withTimeout(runTick({ cfg, state, nowMs: now, tape: feed?.tape, persist: () => saveState(cfg.statePath, state), clock: Date.now }), cfg.tickTimeoutSec * 1000);
      const g = r.gate;
      console.log(`#${round} ${fmtBkk(now)} px=${g.priceNow ?? '—'} move=${g.movePct.toFixed(2)}% vol x${g.volRatio.toFixed(1)} gate=${g.open ? 'OPEN' : 'closed'} (${g.reason}) ${r.ironflowDiag || ''}` +
        (r.ironflowCalled ? ` ironflow=${r.ironflow.ok ? 'ok' : 'fail ' + r.ironflow.status} +${r.added}` : '') +
        (r.alerts.length ? ` ALERTS=${r.alerts.map((a) => `${a.side}:${a.tg?.status}`).join(',')}` : '') +
        (r.verdict ? ` EXIT_VERDICT=${r.verdict.kind} tg=${r.verdict.tg?.status}` : '') +
        (state.outbox.length ? ` OUTBOX=${state.outbox.length}` : ''));
    } catch (e) {
      console.log(`#${round} tick error: ${e?.message || e}`);
    }
    try { await saveState(cfg.statePath, state); } catch (e) { console.log(`state save failed: ${e?.message || e}`); }
    if (once) break;
    const next = start + round * cfg.pollIntervalSec * 1000;
    if (next - start >= cfg.runDurationSec * 1000) break;
    const wait = next - Date.now();
    if (wait > 0) await sleep(wait);
  }
  feed?.close();
  console.log(`zec-scanner done: ticks=${state.stats.ticks} ironflowCalls=${state.stats.ironflowCalls} alerts=${state.stats.alerts}`);
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  main().catch((e) => { console.error(e); process.exit(1); });
}