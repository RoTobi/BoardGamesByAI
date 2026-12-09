'use strict';
/* =========================================================================
   Spiele-Server: kleiner WebSocket-Vermittler ("Relay") für Online-Partien
   - keine externen Pakete nötig (nur Node.js ab Version 18)
   - Räume mit 4-stelligem Code; der Gastgeber-Browser führt das Spiel,
     der Server leitet Nachrichten nur zwischen Gastgeber und Mitspielern weiter
   - liefert optional auch die Spieldateien aus (Ordner "public")
   Start:  node server.js        (Port über Umgebungsvariable PORT, Standard 8080)
   ========================================================================= */
const http = require('http');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const PORT = Number(process.env.PORT) || 8080;
const STATIC_DIR = path.resolve(process.env.STATIC_DIR || path.join(__dirname, 'public'));
const MAX_MSG = 1024 * 1024;          // 1 MB je Nachricht
const MAX_ROOMS = 500;
const MAX_PEERS = 8;
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8',
  '.json': 'application/json', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.ico': 'image/x-icon',
  '.mp3': 'audio/mpeg', '.m4a': 'audio/mp4', '.wav': 'audio/wav', '.ogg': 'audio/ogg', '.webmanifest': 'application/manifest+json' };

/* ---------------------------- HTTP (statische Dateien) ---------------------------- */
const server = http.createServer((req, res) => {
  const url = (req.url || '/').split('?')[0];
  if (url === '/health') { res.writeHead(200, { 'Content-Type': 'text/plain' }); res.end('ok'); return; }
  if (url === '/status') {
    res.writeHead(200, { 'Content-Type': 'application/json', 'Access-Control-Allow-Origin': '*' });
    res.end(JSON.stringify({ rooms: rooms.size, uptime: Math.round(process.uptime()) })); return;
  }
  let rel;
  try { rel = decodeURIComponent(url); } catch (e) { res.writeHead(400); res.end(); return; }
  if (rel.endsWith('/')) rel += 'index.html';
  const file = path.resolve(STATIC_DIR, '.' + rel);
  if (!file.startsWith(STATIC_DIR)) { res.writeHead(403); res.end(); return; }
  fs.readFile(file, (err, data) => {
    if (err) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Der Spiele-Server läuft. (Datei nicht gefunden: ' + rel + ')'); return;
    }
    res.writeHead(200, { 'Content-Type': MIME[path.extname(file).toLowerCase()] || 'application/octet-stream', 'Cache-Control': 'no-cache' });
    res.end(data);
  });
});

/* ---------------------------- minimale WebSocket-Implementierung ---------------------------- */
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
let nextId = 1;

class Conn {
  constructor(sock) {
    this.sock = sock; this.id = 'c' + (nextId++); this.buf = Buffer.alloc(0); this.frag = null; this.alive = true;
    this.room = null; this.isHost = false; this.closed = false; this.onmessage = null; this.onclose = null;
    sock.on('data', d => this._data(d));
    sock.on('close', () => this._closed());
    sock.on('error', () => this._closed());
  }
  _data(d) {
    this.buf = Buffer.concat([this.buf, d]);
    for (;;) {
      if (this.buf.length < 2) return;
      const b0 = this.buf[0], b1 = this.buf[1], fin = (b0 & 0x80) !== 0, op = b0 & 0x0f, masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f, off = 2;
      if (len === 126) { if (this.buf.length < 4) return; len = this.buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (this.buf.length < 10) return; const hi = this.buf.readUInt32BE(2); len = hi * 4294967296 + this.buf.readUInt32BE(6); off = 10; }
      if (len > MAX_MSG) { this.close(1009); return; }
      const need = off + (masked ? 4 : 0) + len;
      if (this.buf.length < need) return;
      let payload = this.buf.subarray(off + (masked ? 4 : 0), need);
      if (masked) { const m = this.buf.subarray(off, off + 4); payload = Buffer.from(payload); for (let i = 0; i < payload.length; i++) payload[i] ^= m[i & 3]; }
      this.buf = this.buf.subarray(need);
      if (op === 0x8) { this.close(1000); return; }
      if (op === 0x9) { this._send(0xA, payload); continue; }
      if (op === 0xA) { this.alive = true; continue; }
      if (op === 0x1 || op === 0x2) { this.frag = fin ? null : [payload]; if (fin && op === 0x1) this._msg(payload); continue; }
      if (op === 0x0 && this.frag) {
        this.frag.push(payload);
        if (this.frag.reduce((a, b) => a + b.length, 0) > MAX_MSG) { this.close(1009); return; }
        if (fin) { const all = Buffer.concat(this.frag); this.frag = null; this._msg(all); }
      }
    }
  }
  _msg(buf) {
    this.alive = true;
    let o; try { o = JSON.parse(buf.toString('utf8')); } catch (e) { return; }
    if (o && typeof o === 'object' && this.onmessage) this.onmessage(o);
  }
  _send(op, payload) {
    if (this.closed) return;
    const len = payload.length; let head;
    if (len < 126) { head = Buffer.alloc(2); head[1] = len; }
    else if (len < 65536) { head = Buffer.alloc(4); head[1] = 126; head.writeUInt16BE(len, 2); }
    else { head = Buffer.alloc(10); head[1] = 127; head.writeUInt32BE(Math.floor(len / 4294967296), 2); head.writeUInt32BE(len >>> 0, 6); }
    head[0] = 0x80 | op;
    try { this.sock.write(Buffer.concat([head, payload])); } catch (e) { this._closed(); }
  }
  send(o) { this._send(0x1, Buffer.from(JSON.stringify(o), 'utf8')); }
  ping() { this._send(0x9, Buffer.alloc(0)); }
  close(code) {
    if (this.closed) return;
    const p = Buffer.alloc(2); p.writeUInt16BE(code || 1000, 0); this._send(0x8, p);
    try { this.sock.end(); } catch (e) {} this._closed();
  }
  _closed() { if (this.closed) return; this.closed = true; try { this.sock.destroy(); } catch (e) {} if (this.onclose) this.onclose(); }
}

server.on('upgrade', (req, sock) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers.upgrade || '').toLowerCase() !== 'websocket') { sock.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  sock.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  sock.setNoDelay(true); sock.setKeepAlive(true, 30000);
  onConnect(new Conn(sock));
});

/* ---------------------------- Räume ---------------------------- */
const rooms = new Map();   // code -> { code, game, host: Conn, peers: Map<id,Conn>, created }
const ALPH = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
function newCode() {
  for (let k = 0; k < 50; k++) {
    let c = ''; for (let i = 0; i < 4; i++) c += ALPH[crypto.randomInt(ALPH.length)];
    if (!rooms.has(c)) return c;
  }
  return null;
}
const clean = (s, n) => String(s || '').replace(/[<>&"]/g, '').trim().slice(0, n || 16);

function onConnect(c) {
  c.onmessage = o => {
    switch (o.t) {
      case 'create': {
        if (c.room) return;
        if (rooms.size >= MAX_ROOMS) { c.send({ t: 'error', msg: 'Der Server ist voll – bitte später erneut versuchen.' }); return; }
        const code = newCode(); if (!code) { c.send({ t: 'error', msg: 'Kein Raumcode frei.' }); return; }
        const room = { code, game: clean(o.game, 24), host: c, peers: new Map(), created: Date.now() };
        rooms.set(code, room); c.room = room; c.isHost = true;
        c.send({ t: 'created', code, cid: c.id });
        log('Raum ' + code + ' erstellt (' + room.game + ')');
        break;
      }
      case 'join': {
        if (c.room) return;
        const room = rooms.get(String(o.code || '').toUpperCase().trim());
        if (!room) { c.send({ t: 'error', msg: 'Raum nicht gefunden. Stimmt der Code?' }); return; }
        if (o.game && room.game && clean(o.game, 24) !== room.game) { c.send({ t: 'error', msg: 'Dieser Raum gehört zu einem anderen Spiel (' + room.game + ').' }); return; }
        if (room.peers.size >= MAX_PEERS) { c.send({ t: 'error', msg: 'Der Raum ist voll.' }); return; }
        room.peers.set(c.id, c); c.room = room;
        c.send({ t: 'joined', code: room.code, cid: c.id });
        room.host.send({ t: 'peer', cid: c.id, name: clean(o.name, 16) || 'Gast', token: clean(o.token, 40) });
        break;
      }
      case 'msg': {
        const room = c.room; if (!room) return;
        if (c.isHost) {
          if (o.to === 'all') room.peers.forEach(p => p.send({ t: 'msg', d: o.d }));
          else { const p = room.peers.get(o.to); if (p) p.send({ t: 'msg', d: o.d }); }
        } else room.host.send({ t: 'msg', from: c.id, d: o.d });
        break;
      }
      case 'kick': {
        const room = c.room; if (!room || !c.isHost) return;
        const p = room.peers.get(o.cid); if (p) { p.send({ t: 'kicked' }); p.close(1000); }
        break;
      }
      case 'ping': c.send({ t: 'pong' }); break;
    }
  };
  c.onclose = () => {
    const room = c.room; if (!room) return;
    if (c.isHost) {
      room.peers.forEach(p => { p.send({ t: 'hostleft' }); p.room = null; p.close(1000); });
      rooms.delete(room.code); log('Raum ' + room.code + ' geschlossen');
    } else if (room.peers.delete(c.id)) {
      room.host.send({ t: 'peerleft', cid: c.id });
    }
  };
}

/* Verbindungen am Leben halten (viele Hoster trennen ruhige Verbindungen) */
setInterval(() => {
  rooms.forEach(room => {
    [room.host, ...room.peers.values()].forEach(c => {
      if (!c.alive) { c.close(1001); return; }
      c.alive = false; c.ping();
    });
  });
}, 25000);

function log(s) { console.log(new Date().toISOString().slice(11, 19) + ' ' + s); }

server.listen(PORT, () => log('Spiele-Server läuft auf Port ' + PORT + ' – statische Dateien aus ' + STATIC_DIR));
