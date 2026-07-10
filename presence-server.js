/* ============================================================
   VINtel — Presence + Conflict server (authoritative)

   Why server-side: conflict detection MUST live here. If two
   buyers' phones each decide locally "am I in conflict?", they
   can disagree. The server holds the single source of truth for
   who is on which unit, and who locked it first.

   Rooms          = one dealer account (accountId)
   Presence       = { buyerId, name, status, target, lockedAt }
   status         = 'available' | 'inspecting' | 'bidding'
   target         = { lane, run, vin } or null
   Conflict rule  = 2+ buyers on the SAME unit where at least one
                    is bidding/inspecting. Earliest lockedAt = primary;
                    later buyer(s) get warned to stand down.

   Deploy: any Node host (Railway/Render/Fly). `npm start`.
   Test:   open vintel.html in two browser tabs with WS_ENDPOINT set.
   ============================================================ */

const { WebSocketServer } = require('ws');
const http = require('http');

const PORT = process.env.PORT || 8080;
const HEARTBEAT_MS = 15000;

// ---- Supabase (auth + conflict ledger) ----
// Set these three env vars in production. If SUPABASE_URL is unset the
// server runs in OPEN DEV MODE (no auth) and logs a loud warning.
const SUPABASE_URL = process.env.SUPABASE_URL || '';
const SUPABASE_ANON = process.env.SUPABASE_ANON_KEY || '';
const SERVICE_KEY = process.env.SUPABASE_SERVICE_ROLE_KEY || '';
if (!SUPABASE_URL) console.warn('⚠ OPEN DEV MODE — no SUPABASE_URL set. Do NOT expose this to real dealers.');

// Validate an access token → auth user id (no crypto deps; asks Supabase)
async function validateToken(accessToken) {
  const r = await fetch(`${SUPABASE_URL}/auth/v1/user`, {
    headers: { apikey: SUPABASE_ANON, Authorization: `Bearer ${accessToken}` }
  });
  if (!r.ok) return null;
  const u = await r.json();
  return u && u.id ? u.id : null;
}

// auth user id → seat + dealer. THE ROOM IS SERVER-DERIVED from the seat
// row — the client never picks its own account. Impersonation dies here.
async function resolveSeat(authUserId) {
  const q = `${SUPABASE_URL}/rest/v1/buyers?auth_user_id=eq.${authUserId}&active=eq.true` +
            `&select=id,name,dealer_id,dealers(account_code,name)`;
  const r = await fetch(q, { headers: { apikey: SERVICE_KEY, Authorization: `Bearer ${SERVICE_KEY}` } });
  if (!r.ok) return null;
  const rows = await r.json();
  if (!rows.length || !rows[0].dealers) return null;
  return {
    buyerId: rows[0].id, name: rows[0].name,
    dealerId: rows[0].dealer_id, accountCode: rows[0].dealers.account_code
  };
}

// Write every detected conflict to the ROI ledger (fire-and-forget)
function logConflict(dealerId, unit, primaryName, contenders) {
  if (!SUPABASE_URL || !dealerId) return;
  fetch(`${SUPABASE_URL}/rest/v1/conflict_log`, {
    method: 'POST',
    headers: { apikey: SERVICE_KEY, Authorization: `Bearer ${SERVICE_KEY}`,
               'content-type': 'application/json', Prefer: 'return=minimal' },
    body: JSON.stringify({
      dealer_id: dealerId, unit_key: unitKey(unit), vin: unit.vin || null,
      primary_buyer: primaryName,
      contenders: contenders.map(c => ({ name: c.name, status: c.status }))
    })
  }).catch(() => {});
}

// de-dupe ledger writes: one row per unit per room per 10 minutes
const recentLogs = new Map();
function shouldLog(accountId, key) {
  const k = accountId + '|' + key, now = Date.now();
  if (recentLogs.get(k) && now - recentLogs.get(k) < 600000) return false;
  recentLogs.set(k, now); return true;
}

// accountId -> Map(buyerId -> presence)
const rooms = new Map();
// socket -> { accountId, buyerId }
const meta = new WeakMap();

const room = (id) => rooms.get(id) || rooms.set(id, new Map()).get(id);
const unitKey = (u) => u ? `${u.lane}${String(u.run).padStart(2, '0')}` : null;

function roster(accountId) {
  return [...room(accountId).values()].map(p => ({
    buyerId: p.buyerId, name: p.name, status: p.status, target: p.target
  }));
}

function send(ws, type, payload) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify({ type, ...payload }));
}
function broadcast(accountId, type, payload) {
  for (const [, p] of room(accountId)) send(p.ws, type, payload);
}
function pushPresence(accountId) {
  broadcast(accountId, 'presence', { roster: roster(accountId) });
}

// --- authoritative conflict engine ---
function evaluateConflicts(accountId, unit) {
  if (!unit) return;
  const key = unitKey(unit);
  const contenders = [...room(accountId).values()]
    .filter(p => p.target && unitKey(p.target) === key &&
                 (p.status === 'bidding' || p.status === 'inspecting'))
    .sort((a, b) => a.lockedAt - b.lockedAt);

  if (contenders.length < 2) return;
  const primary = contenders[0];

  // ROI ledger write — one row per unit per room per 10 min
  if (primary.dealerId && shouldLog(accountId, key)) {
    logConflict(primary.dealerId, unit, primary.name, contenders);
  }

  for (const p of contenders) {
    const other = primary.buyerId === p.buyerId ? contenders[1] : primary;
    send(p.ws, 'conflict', {
      unit: { key, ...unit },
      primary: primary.buyerId === p.buyerId,
      withBuyer: { name: other.name, buyerId: other.buyerId, status: other.status },
      contenders: contenders.map(c => ({ name: c.name, status: c.status }))
    });
  }
}

// ---- valuation proxy (MarketCheck) ----
// The reseller API key lives HERE, never in the browser. Per-VIN cache
// (24h) is the data-COGS control: 5 buyers viewing the same car = 1 call.
const MARKETCHECK_KEY = process.env.MARKETCHECK_API_KEY || '';
const valCache = new Map(); // vin -> { at, data }
const VAL_TTL = 24 * 60 * 60 * 1000;

async function marketcheckVal(vin, ymmt) {
  const hit = valCache.get(vin);
  if (hit && Date.now() - hit.at < VAL_TTL) return { ...hit.data, cached: true };

  // 1) VIN-exact comps from active retail listings
  let url = `https://mc-api.marketcheck.com/v2/search/car/active?api_key=${MARKETCHECK_KEY}` +
            `&vin=${encodeURIComponent(vin)}&stats=price&rows=0`;
  let r = await fetch(url);
  let j = r.ok ? await r.json() : null;
  let stats = j && j.stats && j.stats.price;

  // 2) fallback: year/make/model(/trim) comps
  if (!stats || !stats.count) {
    const q = new URLSearchParams({ api_key: MARKETCHECK_KEY, stats: 'price', rows: '0',
      year: ymmt.year || '', make: ymmt.make || '', model: ymmt.model || '' });
    if (ymmt.trim) q.set('trim', ymmt.trim);
    r = await fetch(`https://mc-api.marketcheck.com/v2/search/car/active?${q}`);
    j = r.ok ? await r.json() : null;
    stats = j && j.stats && j.stats.price;
  }
  if (!stats || !stats.count) return null;

  const data = {
    retailAvg: Math.round(stats.mean),
    retailMedian: Math.round(stats.median || stats.mean),
    sampleSize: stats.count, source: 'marketcheck', cached: false
  };
  valCache.set(vin, { at: Date.now(), data });
  return data;
}

// ---- VIN decode (NHTSA vPIC — free, no key) + batch workup ----
const decodeCache = new Map(); // vin -> { at, data }
async function decodeVin(vin) {
  const hit = decodeCache.get(vin);
  if (hit && Date.now() - hit.at < VAL_TTL) return hit.data;
  const r = await fetch(`https://vpic.nhtsa.dot.gov/api/vehicles/DecodeVinValues/${encodeURIComponent(vin)}?format=json`);
  if (!r.ok) return null;
  const j = await r.json();
  const row = j.Results && j.Results[0];
  if (!row || !row.Make) return null;
  const cap = s => s ? s.charAt(0) + s.slice(1).toLowerCase() : s;
  const data = { year: row.ModelYear || '', make: cap(row.Make), model: row.Model || '', trim: row.Trim || '' };
  decodeCache.set(vin, { at: Date.now(), data });
  return data;
}

// Run a whole sheet concurrently: decode (free) + valuation (cached).
// This is the pre-auction wedge: hours of per-VIN double entry → one call.
async function batchWorkup(units) {
  const CONC = 8;
  const out = new Array(units.length);
  let idx = 0;
  async function worker() {
    while (idx < units.length) {
      const i = idx++;
      const u = units[i];
      const row = { vin: u.vin, miles: u.miles || null };
      try {
        const d = await decodeVin(u.vin);
        if (d) Object.assign(row, d);
        if (MARKETCHECK_KEY && d) {
          const v = await marketcheckVal(u.vin, d);
          if (v) Object.assign(row, v);
        }
      } catch (e) { /* row stays partial; client falls back */ }
      out[i] = row;
    }
  }
  await Promise.all(Array.from({ length: Math.min(CONC, units.length) }, worker));
  return out;
}

// ---- vehicle history seam (CARFAX / AutoCheck) ----
// There is no public history API: both run on DEALER account credentials.
// When a dealer's creds are wired (v1.1), implement fetchHistory() here and
// merge {acc, owners, title, recall, source} into batch rows. Until then
// /valbatch returns decode+valuation and the client marks history DEMO.
// Do not fake live history — buyers bid on it.

const server = http.createServer(async (req, res) => {
  const cors = { 'access-control-allow-origin': '*',
                 'access-control-allow-headers': 'authorization,content-type' };
  if (req.method === 'OPTIONS') { res.writeHead(204, cors); return res.end(); }
  if (req.url === '/health') { res.writeHead(200, cors); return res.end('ok'); }

  // POST /valbatch  {units:[{vin,miles}]}  (Bearer token required in prod)
  if (req.url === '/valbatch' && req.method === 'POST') {
    const out = (code, o) => { res.writeHead(code, { ...cors, 'content-type': 'application/json' }); res.end(JSON.stringify(o)); };
    if (SUPABASE_URL) {
      const tok = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
      const uid = tok ? await validateToken(tok) : null;
      if (!uid || !(await resolveSeat(uid))) return out(401, { error: 'sign in required' });
    }
    let body = '';
    req.on('data', c => { body += c; if (body.length > 200000) req.destroy(); });
    req.on('end', async () => {
      try {
        const { units } = JSON.parse(body);
        if (!Array.isArray(units) || !units.length) return out(400, { error: 'units[] required' });
        const rows = await batchWorkup(units.slice(0, 100));
        out(200, { rows, valuation: MARKETCHECK_KEY ? 'marketcheck' : 'none', history: 'none' });
      } catch (e) { out(400, { error: 'bad request' }); }
    });
    return;
  }

  // GET /val?vin=..&year=..&make=..&model=..&trim=..  (Bearer token required)
  if (req.url.startsWith('/val')) {
    const u = new URL(req.url, 'http://x');
    const out = (code, o) => { res.writeHead(code, { ...cors, 'content-type': 'application/json' }); res.end(JSON.stringify(o)); };
    if (!MARKETCHECK_KEY) return out(501, { error: 'no data key configured' });
    if (SUPABASE_URL) {
      const tok = (req.headers.authorization || '').replace(/^Bearer\s+/i, '');
      const uid = tok ? await validateToken(tok) : null;
      if (!uid || !(await resolveSeat(uid))) return out(401, { error: 'sign in required' });
    }
    const vin = u.searchParams.get('vin');
    if (!vin) return out(400, { error: 'vin required' });
    try {
      const data = await marketcheckVal(vin, {
        year: u.searchParams.get('year'), make: u.searchParams.get('make'),
        model: u.searchParams.get('model'), trim: u.searchParams.get('trim') });
      return data ? out(200, data) : out(404, { error: 'no comps found' });
    } catch (e) { return out(502, { error: 'data source error' }); }
  }

  res.writeHead(200, { ...cors, 'content-type': 'application/json' });
  res.end(JSON.stringify({
    accounts: rooms.size,
    rooms: [...rooms.entries()].map(([id, r]) => ({ id, buyers: r.size }))
  }));
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', async (raw) => {
    let msg; try { msg = JSON.parse(raw); } catch { return; }

    if (msg.type === 'join') {
      let accountId, buyerId, name, dealerId = null;

      if (SUPABASE_URL) {
        // PRODUCTION PATH — token required; room derived from the seat row
        const uid = msg.accessToken ? await validateToken(msg.accessToken) : null;
        if (!uid) { send(ws, 'error', { code: 'auth', message: 'sign in required' }); return ws.close(); }
        const seat = await resolveSeat(uid);
        if (!seat) { send(ws, 'error', { code: 'no-seat', message: 'no active seat on any dealer account' }); return ws.close(); }
        accountId = seat.accountCode; buyerId = seat.buyerId; name = seat.name; dealerId = seat.dealerId;
      } else {
        // OPEN DEV MODE — client-supplied identity (local testing only)
        const { accountId: a, buyer } = msg;
        if (!a || !buyer || !buyer.id) return;
        accountId = a; buyerId = buyer.id; name = buyer.name || buyer.id;
      }

      room(accountId).set(buyerId, {
        buyerId, name, status: 'available', target: null,
        lockedAt: Date.now(), dealerId, ws
      });
      meta.set(ws, { accountId, buyerId });
      send(ws, 'welcome', { you: { buyerId, name }, roster: roster(accountId) });
      pushPresence(accountId);
      return;
    }

    const m = meta.get(ws);
    if (!m) return;                       // must join before anything else
    const p = room(m.accountId).get(m.buyerId);
    if (!p) return;

    if (msg.type === 'status') {
      p.status = msg.status;
      if (msg.status === 'bidding' || msg.status === 'inspecting') p.lockedAt = Date.now();
      pushPresence(m.accountId);
      evaluateConflicts(m.accountId, p.target);
    }

    if (msg.type === 'target') {
      if (msg.action === 'clear') { p.target = null; }
      else { p.target = { lane: msg.lane, run: msg.run, vin: msg.vin || null }; p.lockedAt = Date.now(); }
      pushPresence(m.accountId);
      evaluateConflicts(m.accountId, p.target);
    }
  });

  ws.on('close', () => {
    const m = meta.get(ws);
    if (!m) return;
    const r = room(m.accountId);
    r.delete(m.buyerId);
    if (r.size === 0) rooms.delete(m.accountId);
    else pushPresence(m.accountId);
  });
});

// heartbeat: browsers auto-pong protocol pings, so a missed pong = dead tab
const hb = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      const m = meta.get(ws);
      if (m) { room(m.accountId).delete(m.buyerId); pushPresence(m.accountId); }
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, HEARTBEAT_MS);
wss.on('close', () => clearInterval(hb));

server.listen(PORT, () => console.log(`VINtel presence server listening on :${PORT}`));
