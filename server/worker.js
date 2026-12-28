// Сервер общих текстов FLOWROOM. Хранит только зашифрованные данные: ключа у него нет.
import { DurableObject } from 'cloudflare:workers';

const LIMIT = 200000; // знаков в одном сообщении
const PEOPLE = 8;     // подключений к одному тексту

export class Room extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    // проверка связи не будит сервер
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair('ping', 'pong'));
  }
  async doc() {
    return (await this.ctx.storage.get('doc')) || { v: 0, data: null };
  }
  async fetch() {
    if (this.ctx.getWebSockets().length >= PEOPLE) return new Response('Too many connections', { status: 429 });
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    server.send(JSON.stringify({ type: 'state', ...(await this.doc()) }));
    return new Response(null, { status: 101, webSocket: client });
  }
  async webSocketMessage(ws, message) {
    if (typeof message !== 'string' || message.length > LIMIT) return ws.close(1009, 'too big');
    let m;
    try { m = JSON.parse(message); } catch { return; }
    if (m?.type !== 'put' || typeof m.data !== 'string') return;
    const now = await this.doc();
    // писали поверх старой версии: сначала приложение должно объединить правки
    if (m.base !== now.v) return ws.send(JSON.stringify({ type: 'stale', ...now }));
    const next = { v: now.v + 1, data: m.data };
    await this.ctx.storage.put('doc', next);
    ws.send(JSON.stringify({ type: 'ok', v: next.v }));
    const out = JSON.stringify({ type: 'state', ...next });
    for (const other of this.ctx.getWebSockets()) if (other !== ws) try { other.send(out); } catch {}
  }
  async webSocketClose(ws) {
    try { ws.close(1000); } catch {}
  }
}

export default {
  fetch(request, env) {
    const room = new URL(request.url).pathname.match(/^\/room\/([a-f0-9]{32})$/);
    if (!room) return new Response('FLOWROOM: сервер общих текстов работает', { headers: { 'Content-Type': 'text/plain;charset=utf-8' } });
    if (request.headers.get('Upgrade') !== 'websocket') return new Response('WebSocket only', { status: 426 });
    return env.ROOMS.get(env.ROOMS.idFromName(room[1])).fetch(request);
  },
};
