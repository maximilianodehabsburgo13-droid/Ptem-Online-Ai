// Relay multijugador para Cloudflare Workers + Durable Objects (WebSocket Hibernation).
// Un único Durable Object ("hub") gestiona todas las salas.
// Las salas se guardan en un Map en memoria (código -> sockets); se reconstruye solo al despertar de la hibernación.
import { DurableObject } from "cloudflare:workers";

const MG = 19792; // paquete de juego
const MC = 19793; // control cliente -> servidor (unirse)
const MR = 19794; // respuesta servidor -> cliente
const MAX_PLAYERS = 8;
const ALPHA = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
const PUBLIC_RE = /^PUB\d{1,2}$/;

function reply(status, id, code) {
  const b = new ArrayBuffer(12 + code.length + 1), d = new DataView(b);
  d.setUint32(0, MR, true);
  d.setUint32(4, status, true);
  d.setUint32(8, id, true);
  for (let i = 0; i < code.length; i++) d.setUint8(12 + i, code.charCodeAt(i));
  return b;
}

const PONG = reply(9, 0, ""); // se reutiliza: no se crea un buffer por cada latido

function byePacket(id) {
  const b = new ArrayBuffer(41), d = new DataView(b);
  d.setUint32(0, MG, true);
  d.setUint32(4, id, true);
  d.setUint32(12, 2, true); // flags: bit1 = el jugador se fue
  return b;
}

export default {
  async fetch(request, env) {
    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("Relay multijugador OK", { status: 200 });
    }
    return env.HUB.get(env.HUB.idFromName("hub")).fetch(request);
  },
};

export class Hub extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.cache = new WeakMap();   // ws -> { room, id }
    this.rooms = new Map();       // código -> Set<ws>
    for (const ws of ctx.getWebSockets()) {
      const a = this.att(ws);
      if (a.room) this.addToRoom(ws, a.room);
    }
  }

  async fetch(request) {
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    this.setAtt(server, { room: "", id: 0 });
    return new Response(null, { status: 101, webSocket: client });
  }

  att(ws) {
    let a = this.cache.get(ws);
    if (!a) {
      a = ws.deserializeAttachment() || { room: "", id: 0 };
      this.cache.set(ws, a);
    }
    return a;
  }
  setAtt(ws, a) {
    this.cache.set(ws, a);
    try { ws.serializeAttachment(a); } catch (e) {}
  }
  addToRoom(ws, code) {
    let set = this.rooms.get(code);
    if (!set) { set = new Set(); this.rooms.set(code, set); }
    set.add(ws);
  }
  size(code) {
    const set = this.rooms.get(code);
    return set ? set.size : 0;
  }

  async webSocketMessage(ws, msg) {
    if (typeof msg === "string") return;
    const len = msg.byteLength;
    if (len < 5 || len > 1024) return;
    const dv = new DataView(msg), magic = dv.getUint32(0, true), a = this.att(ws);

    if (magic === MC) return this.join(ws, a, dv, msg);
    if (magic !== MG || !a.room || len < 41) return;

    dv.setUint32(4, a.id, true); // el servidor fija el ID: nadie puede suplantar a otro
    const set = this.rooms.get(a.room);
    if (set) for (const w of set) if (w !== ws) { try { w.send(msg); } catch (e) {} }
    // paquetes "completos" (cada ~500 ms) -> el servidor responde con un pong para detectar caídas
    if (dv.getUint32(12, true) & 4) { try { ws.send(PONG); } catch (e) {} }
  }

  join(ws, a, dv, msg) {
    if (a.room) return;
    const mode = dv.getUint8(4); // 0 unirse, 1 crear, 2 unirse o crear (reconexión), 3 sala pública
    let code = "";
    for (const c of new Uint8Array(msg, 5)) { if (c === 0) break; code += String.fromCharCode(c); }
    code = code.toUpperCase().replace(/[^A-Z0-9]/g, "").slice(0, 8);

    if (mode === 3) {
      // sala pública: la primera "PUBn" con hueco (los códigos privados nunca empiezan por PUB)
      code = "PUB1";
      for (let n = 1; n <= 60; n++) {
        const c = "PUB" + n;
        if (this.size(c) < MAX_PLAYERS) { code = c; break; }
      }
    } else if (mode === 1) {
      do {
        const r = crypto.getRandomValues(new Uint8Array(5));
        code = Array.from(r, (x) => ALPHA[x % 32]).join("");
      } while (this.rooms.has(code) || code.startsWith("PUB"));
    }
    const n = this.size(code);
    if (!code || (mode === 0 && !n && !PUBLIC_RE.test(code))) return ws.send(reply(1, 0, ""));
    if (n >= MAX_PLAYERS) return ws.send(reply(2, 0, ""));

    const used = new Set();
    const set = this.rooms.get(code);
    if (set) for (const w of set) used.add(this.att(w).id);
    let id;
    do { id = 1 + Math.floor(Math.random() * 65000); } while (used.has(id));
    this.setAtt(ws, { room: code, id });
    this.addToRoom(ws, code);
    ws.send(reply(0, id, code));
  }

  leave(ws) {
    const a = this.att(ws);
    if (!a.room) return;
    const code = a.room;
    this.setAtt(ws, { room: "", id: 0 });
    const set = this.rooms.get(code);
    if (!set) return;
    set.delete(ws);
    if (!set.size) { this.rooms.delete(code); return; }
    const bye = byePacket(a.id);
    for (const w of set) { try { w.send(bye); } catch (e) {} }
  }

  async webSocketClose(ws, code, reason) {
    this.leave(ws);
    try { ws.close(code, reason); } catch (e) {}
  }
  async webSocketError(ws) {
    this.leave(ws);
  }
}
