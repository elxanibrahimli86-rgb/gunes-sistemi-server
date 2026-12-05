// Günəş sistemi – multiplayer serveri (Cloudflare Worker + Durable Object)
// Hər otaq kodu (məs. K7P2X) bir Durable Object nümunəsidir. Maksimum 12 oyunçu.
import { DurableObject } from "cloudflare:workers";

const MAX_PLAYERS = 12;
const PROTOCOL = 1;

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    const m = url.pathname.match(/^\/room\/([A-Za-z0-9]{3,12})$/);
    if (!m) {
      return new Response("Günəş sistemi serveri işləyir ✔ (protokol " + PROTOCOL + ")", {
        headers: { "content-type": "text/plain; charset=utf-8" },
      });
    }
    if (req.headers.get("Upgrade") !== "websocket") {
      return new Response("WebSocket lazımdır", { status: 426 });
    }
    const stub = env.ROOMS.get(env.ROOMS.idFromName(m[1].toUpperCase()));
    return stub.fetch(req);
  },
};

const rid = () => Math.random().toString(36).slice(2, 8);
const num = (a, n) => Array.isArray(a) && a.length === n && a.every((v) => typeof v === "number" && Number.isFinite(v));
const send = (ws, o) => { try { ws.send(JSON.stringify(o)); } catch (e) {} };

export class Room extends DurableObject {
  async fetch(req) {
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    if (this.ctx.getWebSockets().length >= MAX_PLAYERS) {
      server.accept();
      send(server, { t: "full" });
      server.close(4001, "full");
      return new Response(null, { status: 101, webSocket: client });
    }
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({ id: rid(), name: "", j: Date.now(), ok: false });
    return new Response(null, { status: 101, webSocket: client });
  }

  players(skip) {
    return this.ctx.getWebSockets()
      .filter((s) => s !== skip)
      .map((s) => s.deserializeAttachment())
      .filter((a) => a && a.ok)
      .sort((x, y) => x.j - y.j || (x.id < y.id ? -1 : 1));
  }

  hostId(skip) {
    const p = this.players(skip);
    return p.length ? p[0].id : null;
  }

  broadcast(o, except, skip) {
    const s = JSON.stringify(o);
    for (const w of this.ctx.getWebSockets()) {
      if (w === except || w === skip) continue;
      const a = w.deserializeAttachment();
      if (a && a.ok) { try { w.send(s); } catch (e) {} }
    }
  }

  async webSocketMessage(ws, msg) {
    if (typeof msg !== "string" || msg.length > 2048) return;
    let d;
    try { d = JSON.parse(msg); } catch (e) { return; }
    const a = ws.deserializeAttachment();
    if (!a || !d || typeof d.t !== "string") return;

    if (d.t === "ping") { send(ws, { t: "pong", c: d.c, now: Date.now() }); return; }

    if (d.t === "hello") {
      if (a.ok) return;
      if (d.v !== PROTOCOL) { send(ws, { t: "bad_version", need: PROTOCOL }); ws.close(4002, "version"); return; }
      const name = String(d.name || "Oyunçu").replace(/[^\p{L}\p{N} _.-]/gu, "").slice(0, 16) || "Oyunçu";
      const before = this.hostId();
      ws.serializeAttachment({ ...a, name, ok: true });
      let epoch = await this.ctx.storage.get("epoch");
      if (!epoch) { epoch = Date.now(); await this.ctx.storage.put("epoch", epoch); }
      const started = !!(await this.ctx.storage.get("started"));
      send(ws, { t: "welcome", v: PROTOCOL, id: a.id, epoch, now: Date.now(), started,
        host: this.hostId(), players: this.players().map((p) => ({ id: p.id, name: p.name })) });
      this.broadcast({ t: "join", id: a.id, name }, ws);
      const h = this.hostId();
      if (h !== before) this.broadcast({ t: "host", id: h });
      return;
    }

    if (!a.ok) return;

    if (d.t === "s") {                       // gəminin vəziyyəti: mövqe, istiqamət, məxsusi sürət
      if (!num(d.p, 3) || !num(d.q, 4) || !num(d.u, 3)) return;
      this.broadcast({ t: "s", id: a.id, p: d.p, q: d.q, u: d.u, ts: Date.now() }, ws);
      return;
    }
    if (d.t === "start") {                   // yalnız otaq sahibi
      if (this.hostId() !== a.id) return;
      await this.ctx.storage.put("started", true);
      this.broadcast({ t: "start", at: Date.now() });
      return;
    }
    if (d.t === "evt") {                     // ümumi hadisə (məs. lazer atəşi) – sonra istifadə üçün
      const k = String(d.k || "").slice(0, 16);
      const body = JSON.stringify(d.d === undefined ? null : d.d);
      if (!k || body.length > 400) return;
      this.broadcast({ t: "evt", id: a.id, k, d: JSON.parse(body) }, ws);
    }
  }

  async webSocketClose(ws, code) { await this.gone(ws, code); }
  async webSocketError(ws) { await this.gone(ws, 1011); }

  async gone(ws, code) {
    const a = ws.deserializeAttachment();
    try { ws.close(code && code !== 1005 && code !== 1006 ? code : 1000, "bye"); } catch (e) {}
    if (!a || !a.ok) return;
    const wasHost = this.hostId() === a.id;
    this.broadcast({ t: "leave", id: a.id }, ws, ws);
    if (wasHost) {
      const h = this.hostId(ws);
      if (h) this.broadcast({ t: "host", id: h }, ws, ws);
    }
    if (this.ctx.getWebSockets().filter((s) => s !== ws).length === 0) {
      await this.ctx.storage.deleteAll();     // otaq boşaldı: təmizlə
    }
  }
}
