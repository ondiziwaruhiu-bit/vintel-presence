/* VINtel presence client (browser).
   Same code is inlined in vintel.html. Import as a module or a <script>.

   Usage:
     const rt = createPresence({
       endpoint: 'wss://your-host',
       accountId: 'dealer-123',
       buyer: { id:'you', name:'Rob', status:'available', target:null },
       onStatus:   s => {},            // 'connecting'|'online'|'offline'
       onPresence: roster => {},       // full room roster on any change
       onConflict: c => {}             // { unit, primary, withBuyer, contenders }
     });
     rt.setTarget({lane:'C', run:42, vin:'...'});   // I'm on this unit
     rt.setStatus('bidding');
     rt.clearTarget();
     rt.close();

   Browser WebSocket auto-responds to the server's protocol ping, so no
   app-level keepalive is needed here — the server heartbeat handles liveness.
*/
export function createPresence({ endpoint, accountId, buyer, onPresence, onConflict, onStatus }) {
  let ws, backoff = 500, closed = false;

  function connect() {
    onStatus && onStatus('connecting');
    try { ws = new WebSocket(endpoint); } catch { return retry(); }
    ws.onopen = () => {
      backoff = 500; onStatus && onStatus('online');
      ws.send(JSON.stringify({ type: 'join', accountId, buyer }));
    };
    ws.onmessage = (e) => {
      let m; try { m = JSON.parse(e.data); } catch { return; }
      if (m.type === 'welcome' || m.type === 'presence') onPresence && onPresence(m.roster);
      if (m.type === 'conflict') onConflict && onConflict(m);
    };
    ws.onclose = () => { onStatus && onStatus('offline'); retry(); };
    ws.onerror = () => { try { ws.close(); } catch {} };
  }
  function retry() { if (closed) return; backoff = Math.min(backoff * 2, 8000); setTimeout(connect, backoff); }
  const live = () => ws && ws.readyState === 1;

  connect();
  return {
    setStatus(status) { buyer.status = status; live() && ws.send(JSON.stringify({ type: 'status', status })); },
    setTarget(unit)   { live() && ws.send(JSON.stringify({ type: 'target', action: 'set', ...unit })); },
    clearTarget()     { live() && ws.send(JSON.stringify({ type: 'target', action: 'clear' })); },
    close()           { closed = true; ws && ws.close(); }
  };
}
