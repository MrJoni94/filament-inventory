// Cloudflare Worker: every minute, read the printer through Bambu Lab's cloud MQTT
// (read-only "pushall" request) and update the filament inventory in Supabase.
// It stands in for the Mac when the Mac is off or away; when the Mac is on the home
// network (printer_status.mode = 'lan', fresh), the worker does nothing.

import { connect } from "cloudflare:sockets";

const MAC_FRESH_MS = 2 * 60 * 1000;
const REPORT_TIMEOUT_MS = 15000;
const REFRESH_BEFORE_MS = 30 * 24 * 3600 * 1000;

export default {
  async scheduled(_event, env, ctx) {
    ctx.waitUntil(run(env).catch(e => console.log("run failed:", e && e.stack || e)));
  },
  async fetch() {
    return new Response("joni-filaments-sync: runs every minute", { headers: { "content-type": "text/plain" } });
  }
};

// ---------------- Supabase ----------------
function sb(env) {
  const base = env.SUPABASE_URL + "/rest/v1/";
  const headers = { apikey: env.SUPABASE_SECRET, Authorization: "Bearer " + env.SUPABASE_SECRET, "content-type": "application/json" };
  const call = async (path, opts = {}) => {
    const r = await fetch(base + path, { ...opts, headers: { ...headers, ...(opts.headers || {}) } });
    if (!r.ok) throw new Error(`supabase ${opts.method || "GET"} ${path}: ${r.status} ${await r.text()}`);
    const t = await r.text();
    return t ? JSON.parse(t) : null;
  };
  return {
    get: path => call(path),
    patch: (path, body) => call(path, { method: "PATCH", body: JSON.stringify(body), headers: { Prefer: "return=minimal" } }),
    insert: (table, body) => call(table, { method: "POST", body: JSON.stringify(body), headers: { Prefer: "return=representation" } }),
    upsert: (table, body) => call(table, { method: "POST", body: JSON.stringify(body), headers: { Prefer: "resolution=merge-duplicates,return=minimal" } })
  };
}

async function kvGet(db, key) {
  const rows = await db.get(`worker_kv?key=eq.${encodeURIComponent(key)}&select=value`);
  return rows && rows[0] ? rows[0].value : null;
}
async function kvSet(db, key, value) {
  await db.upsert("worker_kv", { key, value, updated_at: new Date().toISOString() });
}

// ---------------- Bambu token ----------------
async function bambuAuth(db) {
  const tok = await kvGet(db, "bambu");
  if (!tok || !tok.accessToken || !tok.uid) throw new Error("no Bambu token in worker_kv");
  const exp = tok.expiresAt ? Date.parse(tok.expiresAt) : 0;
  if (tok.refreshToken && exp && exp - Date.now() < REFRESH_BEFORE_MS) {
    try {
      const r = await fetch("https://api.bambulab.com/v1/user-service/user/refreshtoken", {
        method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ refreshToken: tok.refreshToken })
      });
      const j = await r.json();
      if (j.accessToken) {
        tok.accessToken = j.accessToken;
        if (j.refreshToken) tok.refreshToken = j.refreshToken;
        if (j.expiresIn) tok.expiresAt = new Date(Date.now() + j.expiresIn * 1000).toISOString();
        await kvSet(db, "bambu", tok);
      } else console.log("token refresh returned no token");
    } catch (e) { console.log("token refresh failed:", e.message); }
  }
  return tok;
}

// ---------------- minimal MQTT 3.1.1 over TLS ----------------
const enc = new TextEncoder(), dec = new TextDecoder();
function varint(n) { const o = []; do { let b = n % 128; n = Math.floor(n / 128); if (n > 0) b |= 128; o.push(b); } while (n > 0); return o; }
function str(s) { const b = enc.encode(s); return [b.length >> 8, b.length & 255, ...b]; }
function packet(type, body) { return new Uint8Array([type, ...varint(body.length), ...body]); }

async function readReport(auth, env) {
  const sock = connect({ hostname: env.BAMBU_MQTT_HOST, port: 8883 }, { secureTransport: "on" });
  const w = sock.writable.getWriter(), r = sock.readable.getReader();
  const topic = `device/${env.PRINTER_SERIAL}/report`;
  const clientId = "jf-" + crypto.randomUUID().slice(0, 12);
  const connectBody = [...str("MQTT"), 4, 0xC2, 0, 60, ...str(clientId), ...str("u_" + auth.uid), ...str(auth.accessToken)];
  await w.write(packet(0x10, connectBody));
  await w.write(packet(0x82, [0, 1, ...str(topic), 0]));
  const req = JSON.stringify({ pushing: { sequence_id: String(Date.now() % 100000), command: "pushall", version: 1, push_target: 1 } });
  await w.write(packet(0x30, [...str(`device/${env.PRINTER_SERIAL}/request`), ...enc.encode(req)]));

  let buf = new Uint8Array(0);
  const merged = {};
  const deadline = Date.now() + REPORT_TIMEOUT_MS;
  try {
    while (Date.now() < deadline) {
      const chunk = await Promise.race([r.read(), new Promise(res => setTimeout(() => res({ timeout: true }), deadline - Date.now()))]);
      if (chunk.timeout || chunk.done) break;
      const nb = new Uint8Array(buf.length + chunk.value.length); nb.set(buf); nb.set(chunk.value, buf.length); buf = nb;
      // parse complete packets
      for (;;) {
        if (buf.length < 2) break;
        let mult = 1, len = 0, i = 1, b;
        do { if (i >= buf.length) { len = -1; break; } b = buf[i++]; len += (b & 127) * mult; mult *= 128; } while (b & 128);
        if (len < 0 || buf.length < i + len) break;
        const type = buf[0] >> 4, body = buf.subarray(i, i + len);
        buf = buf.slice(i + len);
        if (type === 2 && body[1] !== 0) throw new Error("MQTT connect refused, code " + body[1]);
        if (type === 3) {
          const tl = (body[0] << 8) | body[1];
          const payload = dec.decode(body.subarray(2 + tl)); // QoS 0: no packet id
          try {
            const msg = JSON.parse(payload);
            if (msg.print) Object.assign(merged, msg.print);
            if (msg.print && msg.print.command === "push_status" && msg.print.ams && msg.print.gcode_state) return merged;
          } catch { /* ignore non-JSON */ }
        }
      }
    }
  } finally {
    try { await w.write(new Uint8Array([0xE0, 0])); } catch {}
    try { await sock.close(); } catch {}
  }
  if (!merged.gcode_state) throw new Error("no status report from printer (offline?)");
  return merged;
}

// ---------------- inventory sync ----------------
const hex6 = c => (c || "").slice(0, 6).toUpperCase();
function colorDist(a, b) {
  if (!/^[0-9A-F]{6}$/.test(a) || !/^[0-9A-F]{6}$/.test(b)) return 1e9;
  const p = s => [0, 2, 4].map(i => parseInt(s.slice(i, i + 2), 16));
  const [x, y] = [p(a), p(b)];
  return Math.hypot(x[0] - y[0], x[1] - y[1], x[2] - y[2]);
}
const isRfid = uuid => uuid && !/^0+$/.test(uuid);

function traysFrom(rep) {
  const out = [];
  for (const unit of (rep.ams && rep.ams.ams) || []) {
    const a = Number(unit.id);
    for (const t of unit.tray || []) out.push({ loc: `AMS${a + 1}-${Number(t.id) + 1}`, t });
  }
  return out;
}

async function syncInventory(db, rep) {
  const spools = await db.get("spools?select=*&status=neq.empty");
  const byLoc = new Map(spools.filter(s => s.location && s.location !== "shelf").map(s => [s.location, s]));
  const trays = traysFrom(rep);
  if (!trays.length) return;
  const seen = new Set();
  const moves = []; // [id, patch]

  for (const { loc, t } of trays) {
    seen.add(loc);
    const occupant = byLoc.get(loc);
    const type = (t.tray_type || "").trim();
    if (!type) { if (occupant) moves.push([occupant.id, { location: "shelf" }]); continue; }
    const color = hex6(t.tray_color);

    if (isRfid(t.tray_uuid)) {
      let s = spools.find(x => x.tray_uuid === t.tray_uuid);
      const remain = Number(t.remain);
      const patch = { location: loc, status: "active" };
      if (remain >= 0 && remain <= 100) {
        patch.remaining_pct = remain;
        patch.remaining_g = Math.round((s ? s.initial_weight_g || 1000 : 1000) * remain / 10) / 10;
      }
      if (!s) {
        const [row] = await db.insert("spools", {
          material: type, sub_brand: t.tray_sub_brands || null, brand: "Bambu Lab", color_hex: color,
          color_name: color, diameter: 1.75, initial_weight_g: 1000, tray_uuid: t.tray_uuid, rfid: true, ...patch
        });
        s = row; spools.push(row);
      } else if (s.location !== loc || s.remaining_pct !== patch.remaining_pct) {
        moves.push([s.id, patch]);
      }
      if (occupant && occupant.id !== s.id) moves.push([occupant.id, { location: "shelf" }]);
      continue;
    }

    // non-RFID: keep the occupant if it still matches; otherwise pull the best match off the shelf
    if (occupant && !occupant.rfid && occupant.material === type && colorDist(hex6(occupant.color_hex), color) < 80) continue;
    const cands = spools.filter(x => !x.rfid && x.material === type && (!x.location || x.location === "shelf"))
      .map(x => ({ x, d: colorDist(hex6(x.color_hex), color) }))
      .filter(c => c.d < 80)
      .sort((a, b) => a.d - b.d || (a.x.status === "active" ? -1 : 1) || (a.x.remaining_g ?? 1e9) - (b.x.remaining_g ?? 1e9));
    if (occupant) moves.push([occupant.id, { location: "shelf" }]);
    if (cands.length) { moves.push([cands[0].x.id, { location: loc, status: "active" }]); cands[0].x.location = loc; }
    else console.log(`no shelf spool matches ${loc} ${type} #${color}`);
  }
  for (const [loc, s] of byLoc) if (/^AMS/.test(loc) && !seen.has(loc)) moves.push([s.id, { location: "shelf" }]);

  // apply: shelf moves first, so a spool moved into a slot wins
  moves.sort((a, b) => (a[1].location === "shelf" ? -1 : 1) - (b[1].location === "shelf" ? -1 : 1));
  for (const [id, patch] of moves) await db.patch(`spools?id=eq.${id}`, patch);
  if (moves.length) console.log("spool updates:", JSON.stringify(moves));
}

async function run(env) {
  const db = sb(env);
  const [st] = await db.get("printer_status?id=eq.1&select=*");
  if (st && st.mode === "lan" && Date.now() - Date.parse(st.updated_at) < MAC_FRESH_MS) return; // the Mac is handling it

  let rep;
  try {
    const auth = await bambuAuth(db);
    rep = await readReport(auth, env);
  } catch (e) {
    console.log("printer read failed:", e.message);
    await db.upsert("printer_status", { id: 1, online: false, mode: "cloud", updated_at: new Date().toISOString() });
    return;
  }
  await db.upsert("printer_status", {
    id: 1, state: rep.gcode_state || null, progress: rep.mc_percent ?? null, job_name: rep.subtask_name || null,
    nozzle_temp: rep.nozzle_temper ?? null, bed_temp: rep.bed_temper ?? null, online: true, mode: "cloud",
    updated_at: new Date().toISOString()
  });
  await syncInventory(db, rep);
}

export const _test = { traysFrom, colorDist, packet, varint, str };
