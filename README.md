# VINtel — Real-time presence layer

Authoritative WebSocket server for buyer presence and **bid-conflict detection**.
Conflict logic runs here, not on the phone, so two buyers can never disagree
about who is on a car or who locked it first.

## Run locally
```bash
cd presence-server
npm install
npm start          # listens on :8080
```
Health check: `curl localhost:8080/health` → `ok`
Room state:   `curl localhost:8080/` → JSON of accounts + buyer counts

## Point the prototype at it
In `vintel.html`, set:
```js
const WS_ENDPOINT = 'ws://localhost:8080';        // local
// const WS_ENDPOINT = 'wss://your-host.up.railway.app';  // deployed
```
The ribbon flips from `SIMULATION` to `LIVE`. Open the file in two browser tabs,
set a ceiling on the same unit in both → the second tab gets a conflict warning
and is told to stand down; the first keeps priority.

## Deploy (any Node host)
- **Railway / Render / Fly**: point at this folder, build `npm install`, start `npm start`.
  The host injects `PORT`; the server reads it. Use the `wss://` URL they give you.
- No database. State is in-memory per process — fine for a single instance.
  If you scale past one instance, move room state to Redis (pub/sub) so presence
  is shared across nodes. That's the only change needed for horizontal scale.

## Protocol (client → server)
| type    | payload                                  |
|---------|------------------------------------------|
| join    | `{accountId, buyer:{id,name,status}}`    |
| status  | `{status:'available'|'inspecting'|'bidding'}` |
| target  | `{action:'set', lane, run, vin}` / `{action:'clear'}` |

## server → client
| type     | payload                                             |
|----------|-----------------------------------------------------|
| welcome  | `{you:{buyerId}, roster:[...]}`                      |
| presence | `{roster:[{buyerId,name,status,target}]}`           |
| conflict | `{unit, primary:bool, withBuyer:{name,status}, contenders}` |

`presence-client.js` is the browser client (also inlined in `vintel.html`).
It reconnects with exponential backoff; the server's heartbeat drops dead tabs
every 15s and rebroadcasts the roster.

## Scope note
This handles **presence + conflict** — the part that must be real-time and
authoritative. The live **auction bid feed** (Manheim Simulcast / EDGE Pipeline,
etc.) is a separate integration and is not this server's job; relay bid ceilings
through here only as buyer *intent*, not as the auction's price of record.
