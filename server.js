'use strict';
// rkt-server: servidor multiplayer (WebSocket) do "Roube Comida às 03:00 AM"
// - Cada jogador manda o que está fazendo (posição, porta, PC...) e o servidor
//   repassa para a sala inteira a cada TICK_MS (0,07s).
const http = require('http');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const TICK_MS = 70;          // 0,07s
const MAX_PLAYERS = 4;
const BAD_KEYS = new Set(['__proto__', 'constructor', 'prototype']);

const rooms = new Map();     // nome -> { name, clients:Map, dirty:Map, gone:[] }

const server = http.createServer((req, res) => {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('rkt-server ok');   // /, /health etc. (o Render usa para checar se está vivo)
});

const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

const isObj = v => v && typeof v === 'object' && !Array.isArray(v);
function clean(o) {
  const r = {};
  for (const k of Object.keys(o).slice(0, 40)) {
    if (!BAD_KEYS.has(k) && k.length <= 16) r[k] = o[k];
  }
  return r;
}
function raw(c, str) {
  const ws = c.ws;
  if (ws.readyState === 1 && ws.bufferedAmount < 1e6) ws.send(str);
}
const send = (c, obj) => raw(c, JSON.stringify(obj));

function leave(c) {
  const r = c.room;
  if (!r) return;
  c.room = null;
  r.clients.delete(c.id);
  r.dirty.delete(c.id);
  r.gone.push(c.id);
  if (!r.clients.size) rooms.delete(r.name);
}

wss.on('connection', ws => {
  const c = { id: crypto.randomBytes(4).toString('hex'), ws, room: null, pres: null, tokens: 80, last: Date.now() };
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  ws.on('message', data => {
    // limite simples de mensagens por segundo
    const now = Date.now();
    c.tokens = Math.min(80, c.tokens + (now - c.last) * 0.06);
    c.last = now;
    if (c.tokens < 1) return;
    c.tokens--;

    let m;
    try { m = JSON.parse(data.toString()); } catch (e) { return; }
    if (!isObj(m)) return;

    if (m.t === 'join') {
      if (c.room) return;
      const name = String(m.room || '').toLowerCase();
      if (!/^[a-z0-9-]{3,32}$/.test(name)) return send(c, { t: 'err', m: 'Código de sala inválido.' });
      let r = rooms.get(name);
      if (!r) { r = { name, clients: new Map(), dirty: new Map(), gone: [] }; rooms.set(name, r); }
      if (r.clients.size >= MAX_PLAYERS) return send(c, { t: 'err', m: 'Sala cheia (máximo 4).' });
      c.room = r;
      c.pres = { t: Date.now(), go: 0 };   // "t" (ordem de entrada / host) é sempre do servidor
      r.clients.set(c.id, c);
      const all = {};
      r.clients.forEach((o, id) => { all[id] = o.pres; });
      send(c, { t: 'hi', id: c.id, peers: all });
      r.dirty.set(c.id, Object.assign({}, c.pres));   // avisa os outros que entrou
    } else if (m.t === 'pres' && c.room && isObj(m.d)) {
      const d = clean(m.d);
      delete d.t;
      Object.assign(c.pres, d);
      const dl = c.room.dirty.get(c.id) || {};
      Object.assign(dl, d);
      c.room.dirty.set(c.id, dl);
    } else if (m.t === 'ev' && c.room && isObj(m.d)) {
      const out = JSON.stringify({ t: 'ev', from: c.id, d: m.d });
      c.room.clients.forEach(o => raw(o, out));        // inclui quem mandou
    }
  });

  ws.on('close', () => leave(c));
  ws.on('error', () => leave(c));
});

// A cada 0,07s manda para cada sala só o que mudou
setInterval(() => {
  for (const r of rooms.values()) {
    if (!r.dirty.size && !r.gone.length) continue;
    const p = {};
    r.dirty.forEach((d, id) => { p[id] = d; });
    const out = JSON.stringify({ t: 'snap', p, g: r.gone });
    r.dirty.clear();
    r.gone = [];
    r.clients.forEach(o => raw(o, out));
  }
}, TICK_MS);

// Mantém as conexões vivas (o proxy do Render derruba conexões ociosas)
setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.isAlive) return ws.terminate();
    ws.isAlive = false;
    ws.ping();
  });
}, 25000);

server.listen(PORT, '0.0.0.0', () => console.log('Servidor rodando na porta ' + PORT));
