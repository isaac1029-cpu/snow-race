// Snow Race server: room relay + room list + guest records.
//
// /room/<name>  one Durable Object per room (key = name, lower-cased). Old 1.0 clients use 4-letter codes here too.
//   client -> {t:'b', e, p}      relayed to everyone else in the room
//             {t:'track', p}     presence of this socket, list sent to all
//   server -> {t:'b', e, p} / {t:'pres', s:[...]}
//             {t:'meta', n, pub, el}   1.1: room name as typed, public?, seconds since the race started (-1 = in lobby)
//   1.1 clients connect with ?n=<name as typed>&pub=0|1&i=<player id>; close code 4009 = room is full
// /lobby        room list socket: server -> {t:'rooms', s:[{n,m,c,h,el}]}, client -> {t:'q', n} -> {t:'a', n, ex, full}
// /api/login/*, /auth/cb/*   see login.js
// /api/me, /api/race, /api/delete   guest records in D1 (the guest id is a secret random uuid kept on the phone)
import { DurableObject } from "cloudflare:workers";
import { LOGIN_TABLES, configured, loginApi, loginCallback, unlink } from "./login.js";

const MAX_MSG = 6000, MAX_SOCKETS = 40, MAX_HUMANS = 9;
const EMPTY_MS = 30000;        // an empty room (and its name) is released after 30 s
const ALIVE_MS = 95000;        // clients ping every 25 s; silent sockets are not counted as people
const BEAT_MS = 60000;         // rooms repeat their state to the list this often while someone talks
const ROOM_STALE_MS = 180000;  // the list forgets rooms that stopped reporting
const LIST_MAX = 20;
const MAPS = ["pyeongchang", "niseko", "zermatt", "whistler"];
const NAME_RE = /^[0-9A-Za-zㄱ-ㅎㅏ-ㅣ가-힣]{2,10}$/;

const roomKey = s => String(s || "").normalize("NFC").toLowerCase();
const int = (v, lo, hi) => { v = Math.round(Number(v)); return Number.isFinite(v) ? Math.max(lo, Math.min(hi, v)) : lo; };

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // answer keep-alive pings without waking the object
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    this.meta = null; this.last = null; this.lastAt = 0;
    this.ctx.blockConcurrencyWhile(async () => { this.meta = (await this.ctx.storage.get("meta")) || null; });
  }
  async fetch(req) {
    if (req.headers.get("Upgrade") !== "websocket") return new Response("expected websocket", { status: 426 });
    if (this.ctx.getWebSockets().length >= MAX_SOCKETS) return new Response("room full", { status: 503 });
    const q = new URL(req.url).searchParams, key = q.get("key") || "", name = (q.get("n") || "").normalize("NFC"), id = (q.get("i") || "").slice(0, 20);
    const pair = new WebSocketPair();
    if (name && !this.ctx.getWebSockets().some(w => this.pid(w) === id) && this.people(id).length >= MAX_HUMANS) {
      pair[1].accept(); pair[1].close(4009, "full");
      return new Response(null, { status: 101, webSocket: pair[0] });
    }
    if (!this.meta || (this.meta.emptyAt && Date.now() - this.meta.emptyAt > EMPTY_MS)) {
      // rooms opened by 1.0 clients (no name) never asked to be listed, so they stay private
      const ok = NAME_RE.test(name) && roomKey(name) === key;
      this.meta = { key, n: ok ? name : key, pub: ok && q.get("pub") === "1" ? 1 : 0, race: 0, emptyAt: 0 };
      await this.save();
    } else if (this.meta.emptyAt) { this.meta.emptyAt = 0; await this.save(); }
    this.ctx.acceptWebSocket(pair[1]);
    pair[1].serializeAttachment({ pres: null, at: Date.now() });
    pair[1].send(this.metaMsg());
    return new Response(null, { status: 101, webSocket: pair[0] });
  }
  save() { return this.ctx.storage.put("meta", this.meta); }
  pid(ws) { const a = ws.deserializeAttachment(); return a && a.pres ? String(a.pres.i || "") : ""; }
  metaMsg() { const m = this.meta; return JSON.stringify({ t: "meta", n: m.n, pub: m.pub, el: m.race ? Math.round((Date.now() - m.race) / 1000) : -1 }); }
  presList(gone) {
    const out = [];
    for (const ws of this.ctx.getWebSockets()) { if (ws === gone) continue; const a = ws.deserializeAttachment(); if (a && a.pres) out.push(a.pres); }
    return out;
  }
  // one entry per player whose socket is still answering pings
  people(except, gone) {
    const now = Date.now(), by = new Map();
    for (const ws of this.ctx.getWebSockets()) {
      if (ws === gone) continue;
      const a = ws.deserializeAttachment(); if (!a || !a.pres) continue;
      const ping = this.ctx.getWebSocketAutoResponseTimestamp(ws), seen = Math.max(a.at || 0, ping ? ping.getTime() : 0);
      if (now - seen > ALIVE_MS) continue;
      const id = String(a.pres.i || ""); if (id && id !== except) by.set(id, a.pres);
    }
    return [...by.values()];
  }
  sendAll(msg, gone) { for (const ws of this.ctx.getWebSockets()) if (ws !== gone) { try { ws.send(msg); } catch (e) {} } }
  async webSocketMessage(ws, raw) {
    if (typeof raw !== "string" || raw.length > MAX_MSG) return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== "object") return;
    if (m.t === "b" && typeof m.e === "string") {
      const out = JSON.stringify({ t: "b", e: m.e.slice(0, 16), p: m.p });
      for (const o of this.ctx.getWebSockets()) if (o !== ws) { try { o.send(out); } catch (e) {} }
      if (Date.now() - this.lastAt > BEAT_MS) await this.report(true);
    } else if (m.t === "track" && m.p && typeof m.p === "object") {
      ws.serializeAttachment({ pres: m.p, at: Date.now() });
      this.sendAll(JSON.stringify({ t: "pres", s: this.presList() }));
      await this.report();
    } else if (m.t === "hello") {
      try { ws.send(JSON.stringify({ t: "pres", s: this.presList() })); } catch (e) {}
    }
  }
  async webSocketClose(ws) { try { ws.close(); } catch (e) {} await this.left(ws); }
  async webSocketError(ws) { await this.left(ws); }
  async left(ws) {
    this.sendAll(JSON.stringify({ t: "pres", s: this.presList(ws) }), ws);
    if (!this.meta) return;
    if (!this.ctx.getWebSockets().some(w => w !== ws)) {
      this.meta.emptyAt = Date.now(); this.meta.race = 0; await this.save();
      await this.ctx.storage.setAlarm(Date.now() + EMPTY_MS);
    }
    await this.report(false, ws);
  }
  async alarm() {
    if (!this.meta || !this.meta.emptyAt || this.ctx.getWebSockets().length) return;
    const key = this.meta.key; this.meta = null; this.last = null;
    await this.ctx.storage.deleteAll();
    await this.env.LOBBY.getByName("main").report(key, null);
  }
  // tell the list what this room looks like now (only when something changed, or as a heartbeat)
  async report(beat, gone) {
    const meta = this.meta; if (!meta) return;
    const ppl = this.people(null, gone).sort((a, b) => (a.jt || 0) - (b.jt || 0)), racing = ppl.some(p => p.s === "race" || p.s === "count");
    if (racing !== !!meta.race) { meta.race = racing ? Date.now() : 0; await this.save(); this.sendAll(this.metaMsg(), gone); }
    const host = ppl[0], row = { n: meta.n, pub: meta.pub, m: host && MAPS.includes(host.m) ? host.m : "", c: ppl.slice(0, 5).map(p => int(p.ch, 0, 8)), h: ppl.length, race: meta.race };
    const s = JSON.stringify(row); if (s === this.last && !beat) return;
    this.last = s; this.lastAt = Date.now();
    try { await this.env.LOBBY.getByName("main").report(meta.key, row); } catch (e) { this.last = null; }
  }
}

export class Lobby extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    this.ctx.storage.sql.exec("CREATE TABLE IF NOT EXISTS rooms(k TEXT PRIMARY KEY, at INTEGER, j TEXT)");
  }
  async fetch(req) {
    if (req.headers.get("Upgrade") !== "websocket") return new Response("expected websocket", { status: 426 });
    const pair = new WebSocketPair();
    this.ctx.acceptWebSocket(pair[1]);
    pair[1].send(this.listMsg());
    return new Response(null, { status: 101, webSocket: pair[0] });
  }
  listMsg() {
    const now = Date.now(), L = [];
    this.ctx.storage.sql.exec("DELETE FROM rooms WHERE at < ?", now - ROOM_STALE_MS);
    for (const r of this.ctx.storage.sql.exec("SELECT j FROM rooms")) { const o = JSON.parse(r.j); if (o.pub && o.h > 0) L.push(o); }
    const rank = o => o.h >= MAX_HUMANS ? 2 : o.race ? 1 : 0;
    L.sort((a, b) => rank(a) - rank(b) || b.h - a.h || (a.n < b.n ? -1 : 1));
    return JSON.stringify({ t: "rooms", s: L.slice(0, LIST_MAX).map(o => ({ n: o.n, m: o.m, c: o.c, h: o.h, el: o.race ? Math.round((now - o.race) / 1000) : -1 })) });
  }
  async report(key, row) {
    if (row) this.ctx.storage.sql.exec("INSERT INTO rooms(k,at,j) VALUES(?,?,?) ON CONFLICT(k) DO UPDATE SET at=excluded.at, j=excluded.j", key, Date.now(), JSON.stringify(row));
    else this.ctx.storage.sql.exec("DELETE FROM rooms WHERE k=?", key);
    const W = this.ctx.getWebSockets(); if (!W.length) return;
    const msg = this.listMsg(); if (msg === this.sent) return; this.sent = msg;
    for (const ws of W) { try { ws.send(msg); } catch (e) {} }
  }
  webSocketMessage(ws, raw) {
    if (typeof raw !== "string" || raw.length > 200) return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || m.t !== "q" || typeof m.n !== "string") return;
    const r = this.ctx.storage.sql.exec("SELECT j FROM rooms WHERE k=? AND at>=?", roomKey(m.n), Date.now() - ROOM_STALE_MS).toArray()[0], o = r && JSON.parse(r.j);
    ws.send(JSON.stringify({ t: "a", n: m.n, ex: o ? 1 : 0, full: o && o.h >= MAX_HUMANS ? 1 : 0 }));
  }
  webSocketClose(ws) { try { ws.close(); } catch (e) {} }
  webSocketError() {}
}

// ---------------- guest records (D1) ----------------
const CORS = { "access-control-allow-origin": "*", "access-control-allow-methods": "POST, OPTIONS", "access-control-allow-headers": "content-type", "access-control-max-age": "86400" };
const json = (o, status = 200) => new Response(JSON.stringify(o), { status, headers: { "content-type": "application/json", ...CORS } });
const GID_RE = /^[0-9a-f-]{32,36}$/, KEEP_DAYS = 90, KEEP_RACES = 20;
let schema = null;
function ready(db) {
  if (!schema) schema = db.batch([
    db.prepare("CREATE TABLE IF NOT EXISTS players(g TEXT PRIMARY KEY, n TEXT, ch INTEGER, fc TEXT, plays INTEGER DEFAULT 0, wins INTEGER DEFAULT 0, top3 INTEGER DEFAULT 0, best TEXT DEFAULT '{}', chars TEXT DEFAULT '{}', created INTEGER, seen INTEGER)"),
    db.prepare("CREATE TABLE IF NOT EXISTS races(g TEXT, rid TEXT, at INTEGER, m TEXT, ch INTEGER, rank INTEGER, t INTEGER, hum INTEGER, PRIMARY KEY(g, rid))"),
    db.prepare("CREATE INDEX IF NOT EXISTS players_seen ON players(seen)"),
    ...LOGIN_TABLES.map(t => db.prepare(t)),
  ]).catch(e => { schema = null; throw e; });
  return schema;
}
const view = p => ({ lg: p.lg || "", pic: p.pic || "", n: p.n, ch: p.ch, fc: p.fc, plays: p.plays, wins: p.wins, top3: p.top3, best: JSON.parse(p.best), chars: JSON.parse(p.chars) });
const goodTime = t => Number.isFinite(t) && t >= 30000 && t <= 900000;

async function api(path, b, env) {
  if (path === "/api/conf") return json({ lg: configured(env) });
  const g = String(b.g || ""); if (!GID_RE.test(g)) return json({ err: "g" }, 400);
  const db = env.DB, now = Date.now(); await ready(db);
  const get = (id = g) => db.prepare("SELECT players.*, accounts.p AS lg, accounts.pic AS pic FROM players LEFT JOIN accounts ON accounts.g=players.g WHERE players.g=?").bind(id).first();
  if (path.startsWith("/api/login/")) { const { status, ...o } = await loginApi(path, b, env, g, async id => view(await get(id))); return json(o, status || 200); }
  if (path === "/api/delete") {
    await unlink(db, env, g);
    await db.batch(["players", "races", "accounts", "auth"].map(t => db.prepare("DELETE FROM " + t + " WHERE g=?").bind(g)));
    return json({ ok: 1 });
  }
  const n = String(b.n || "").slice(0, 10), ch = int(b.ch, 0, 8), fc = /^([LEA][^\s<>&"']{0,12}|P[\w\/.\-]{4,180})$/u.test(String(b.fc || "")) ? String(b.fc) : "L";
  // best times kept on the phone before 1.1 are taken over once, when the guest is first seen
  const old = {}; if (b.old && typeof b.old === "object") for (const m of MAPS) { const t = Math.round(Number(b.old[m])); if (goodTime(t)) old[m] = [t, 0]; }
  await db.prepare("INSERT INTO players(g,n,ch,fc,best,created,seen) VALUES(?,?,?,?,?,?,?) ON CONFLICT(g) DO UPDATE SET n=excluded.n, ch=excluded.ch, fc=excluded.fc, seen=excluded.seen")
    .bind(g, n, ch, fc, JSON.stringify(old), now, now).run();
  if (path === "/api/me") return json(view(await get()));
  if (path === "/api/race") {
    const rid = String(b.rid || "").slice(0, 40), t = Math.round(Number(b.t)), rank = int(b.rank, 1, 9), hum = int(b.hum, 1, 9);
    if (!rid || !MAPS.includes(b.m) || !goodTime(t)) return json({ err: "race" }, 400);
    const ins = await db.prepare("INSERT OR IGNORE INTO races(g,rid,at,m,ch,rank,t,hum) VALUES(?,?,?,?,?,?,?,?)").bind(g, rid, now, b.m, ch, rank, t, hum).run();
    if (ins.meta.changes) {
      // practice against bots only counts as a play and a best time
      const p = await get(), best = JSON.parse(p.best), chars = JSON.parse(p.chars), real = hum >= 2;
      if (!best[b.m] || t < best[b.m][0]) best[b.m] = [t, real ? rank : 0];
      chars[ch] = (chars[ch] || 0) + 1;
      await db.batch([
        db.prepare("UPDATE players SET plays=plays+1, wins=wins+?, top3=top3+?, best=?, chars=? WHERE g=?").bind(real && rank === 1 ? 1 : 0, real && rank <= 3 ? 1 : 0, JSON.stringify(best), JSON.stringify(chars), g),
        db.prepare("DELETE FROM races WHERE g=?1 AND rid NOT IN (SELECT rid FROM races WHERE g=?1 ORDER BY at DESC LIMIT ?2)").bind(g, KEEP_RACES),
      ]);
    }
    return json(view(await get()));
  }
  return json({ err: "path" }, 404);
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname === "/lobby") return env.LOBBY.getByName("main").fetch(req);
    if (url.pathname.startsWith("/room/")) {
      let key = ""; try { key = roomKey(decodeURIComponent(url.pathname.slice(6))); } catch (e) {}
      if (!/^[a-z0-9ㄱ-ㅎㅏ-ㅣ가-힣-]{1,40}$/.test(key)) return new Response("bad room", { status: 400 });
      url.searchParams.set("key", key);
      return env.ROOMS.getByName(key).fetch(new Request(url, req));
    }
    if (url.pathname.startsWith("/auth/cb/")) {
      try { await ready(env.DB); return await loginCallback(req, url, env); } catch (e) { console.error(e); return new Response("login error", { status: 500 }); }
    }
    if (url.pathname.startsWith("/api/")) {
      if (req.method === "OPTIONS") return new Response(null, { status: 204, headers: CORS });
      if (req.method !== "POST") return json({ err: "method" }, 405);
      const raw = await req.text(); if (raw.length > 2000) return json({ err: "size" }, 413);
      let b; try { b = JSON.parse(raw); } catch (e) { return json({ err: "json" }, 400); }
      if (!b || typeof b !== "object") return json({ err: "json" }, 400);
      try { return await api(url.pathname, b, env); } catch (e) { console.error(e); return json({ err: "db" }, 500); }
    }
    return new Response("snow-race relay ok", { headers: { "content-type": "text/plain" } });
  },
  async scheduled(ev, env) {
    await ready(env.DB);
    const old = Date.now() - KEEP_DAYS * 86400000;
    await env.DB.batch([
      env.DB.prepare("DELETE FROM races WHERE g IN (SELECT g FROM players WHERE seen < ? AND g NOT IN (SELECT g FROM accounts))").bind(old),
      env.DB.prepare("DELETE FROM players WHERE seen < ? AND g NOT IN (SELECT g FROM accounts)").bind(old),
      env.DB.prepare("DELETE FROM auth WHERE at < ?").bind(Date.now() - 3600000),
    ]);
  },
};
