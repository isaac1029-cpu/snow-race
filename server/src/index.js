// Snow Race realtime relay: one Durable Object per room code.
// Messages from clients:
//   {t:'b', e:event, p:payload}  -> relayed to everyone else in the room
//   {t:'track', p:presence}     -> stored for this socket, presence list sent to all
// Messages to clients:
//   {t:'b', e, p}               -> broadcast from another player
//   {t:'pres', s:[presence...]} -> current presence list
import { DurableObject } from "cloudflare:workers";

const MAX_MSG = 6000, MAX_SOCKETS = 40;

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // answer keep-alive pings without waking the object
    this.ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
  }
  async fetch(req) {
    if (req.headers.get("Upgrade") !== "websocket") return new Response("expected websocket", { status: 426 });
    if (this.ctx.getWebSockets().length >= MAX_SOCKETS) return new Response("room full", { status: 503 });
    const pair = new WebSocketPair();
    this.ctx.acceptWebSocket(pair[1]);
    pair[1].serializeAttachment({ pres: null });
    return new Response(null, { status: 101, webSocket: pair[0] });
  }
  presList() {
    const out = [];
    for (const ws of this.ctx.getWebSockets()) { const a = ws.deserializeAttachment(); if (a && a.pres) out.push(a.pres); }
    return out;
  }
  sendPres(only) {
    const msg = JSON.stringify({ t: "pres", s: this.presList() });
    for (const ws of only ? [only] : this.ctx.getWebSockets()) { try { ws.send(msg); } catch (e) {} }
  }
  async webSocketMessage(ws, raw) {
    if (typeof raw !== "string" || raw.length > MAX_MSG) return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m !== "object") return;
    if (m.t === "b" && typeof m.e === "string") {
      const out = JSON.stringify({ t: "b", e: m.e.slice(0, 16), p: m.p });
      for (const o of this.ctx.getWebSockets()) if (o !== ws) { try { o.send(out); } catch (e) {} }
    } else if (m.t === "track" && m.p && typeof m.p === "object") {
      ws.serializeAttachment({ pres: m.p });
      this.sendPres();
    } else if (m.t === "hello") {
      this.sendPres(ws);
    }
  }
  async webSocketClose(ws) { try { ws.close(); } catch (e) {} this.sendPresSoon(ws); }
  async webSocketError(ws) { this.sendPresSoon(ws); }
  sendPresSoon(gone) {
    const msg = JSON.stringify({ t: "pres", s: this.ctx.getWebSockets().filter(w => w !== gone).map(w => w.deserializeAttachment()).filter(a => a && a.pres).map(a => a.pres) });
    for (const ws of this.ctx.getWebSockets()) if (ws !== gone) { try { ws.send(msg); } catch (e) {} }
  }
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const m = url.pathname.match(/^\/room\/([a-z0-9-]{1,40})$/);
    if (!m) return new Response("snow-race relay ok", { headers: { "content-type": "text/plain" } });
    return env.ROOMS.getByName(m[1]).fetch(req);
  },
};
