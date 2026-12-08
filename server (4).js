'use strict';
/**
 * 증강 테트리스 - 대전 서버
 * 외부 패키지 없이 동작하는 HTTP + WebSocket(RFC 6455) 서버입니다.
 * - GET /          : 게임 화면(index.html)
 * - GET /healthz   : Render 헬스체크
 * - WebSocket      : 같은 포트에서 업그레이드
 *
 * 서버는 "중계 + 방/매칭/승패 관리"만 담당하고, 게임 진행은 각 클라이언트가 합니다.
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const INDEX = path.join(__dirname, 'index.html');
const WS_GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';
const MAX_FRAME = 16 * 1024;

/* ------------------------------ HTTP ------------------------------ */
const server = http.createServer((req, res) => {
  let p = '/';
  try { p = new URL(req.url, 'http://localhost').pathname; } catch (e) { /* ignore */ }
  if (p === '/healthz') { res.writeHead(200, { 'Content-Type': 'text/plain' }); return res.end('ok'); }
  if (p === '/' || p === '/index.html') {
    return fs.readFile(INDEX, (err, data) => {
      if (err) { res.writeHead(500); return res.end('index.html not found'); }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-cache' });
      res.end(data);
    });
  }
  res.writeHead(404, { 'Content-Type': 'text/plain' });
  res.end('Not found');
});

/* --------------------------- WebSocket ---------------------------- */
function encodeFrame(opcode, payload) {
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.from([0x80 | opcode, len]);
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode; header[1] = 126; header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode; header[1] = 127; header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payload]);
}

let nextId = 1;
const conns = new Map();   // id -> Conn
const rooms = new Map();   // code -> room
let waiting = [];          // 빠른 매칭 대기열

class Conn {
  constructor(socket) {
    this.socket = socket;
    this.id = nextId++;
    this.name = '플레이어' + this.id;
    this.room = null;
    this.alive = true;
    this.closed = false;
    this.buf = Buffer.alloc(0);
    this.fragOp = 0;
    this.frags = [];
    this.msgCount = 0;
    this.windowStart = Date.now();

    socket.setNoDelay(true);
    socket.on('data', (chunk) => this.onData(chunk));
    socket.on('close', () => this.onClose());
    socket.on('error', () => this.onClose());
  }

  raw(buf) { if (!this.closed && this.socket.writable) this.socket.write(buf); }
  send(obj) { this.raw(encodeFrame(0x1, Buffer.from(JSON.stringify(obj)))); }
  ping() { this.raw(encodeFrame(0x9, Buffer.alloc(0))); }

  close() {
    if (this.closed) return;
    try { this.raw(encodeFrame(0x8, Buffer.alloc(0))); this.socket.end(); } catch (e) { /* ignore */ }
    this.onClose();
  }

  onClose() {
    if (this.closed) return;
    this.closed = true;
    leaveAll(this);
    conns.delete(this.id);
    try { this.socket.destroy(); } catch (e) { /* ignore */ }
  }

  onData(chunk) {
    this.buf = Buffer.concat([this.buf, chunk]);
    while (this.buf.length >= 2) {
      const b0 = this.buf[0], b1 = this.buf[1];
      const fin = (b0 & 0x80) !== 0;
      const op = b0 & 0x0f;
      const masked = (b1 & 0x80) !== 0;
      let len = b1 & 0x7f;
      let off = 2;
      if (len === 126) {
        if (this.buf.length < 4) return;
        len = this.buf.readUInt16BE(2); off = 4;
      } else if (len === 127) {
        if (this.buf.length < 10) return;
        len = Number(this.buf.readBigUInt64BE(2)); off = 10;
      }
      if (len > MAX_FRAME) return this.close();
      const maskLen = masked ? 4 : 0;
      if (this.buf.length < off + maskLen + len) return;
      let payload = this.buf.subarray(off + maskLen, off + maskLen + len);
      if (masked) {
        const mask = this.buf.subarray(off, off + 4);
        const out = Buffer.alloc(len);
        for (let i = 0; i < len; i++) out[i] = payload[i] ^ mask[i & 3];
        payload = out;
      } else {
        payload = Buffer.from(payload);
      }
      this.buf = this.buf.subarray(off + maskLen + len);
      this.onFrame(fin, op, payload);
      if (this.closed) return;
    }
  }

  onFrame(fin, op, payload) {
    if (op === 0x8) return this.close();
    if (op === 0x9) return this.raw(encodeFrame(0xA, payload));
    if (op === 0xA) { this.alive = true; return; }
    if (op === 0x1 || op === 0x2) { this.fragOp = op; this.frags = [payload]; }
    else if (op === 0x0) { this.frags.push(payload); }
    else return;
    if (!fin) return;
    const data = Buffer.concat(this.frags);
    this.frags = [];
    if (this.fragOp !== 0x1) return;
    // 간단한 속도 제한
    const now = Date.now();
    if (now - this.windowStart > 1000) { this.windowStart = now; this.msgCount = 0; }
    if (++this.msgCount > 120) return this.close();
    let msg;
    try { msg = JSON.parse(data.toString('utf8')); } catch (e) { return; }
    if (msg && typeof msg === 'object') handleMessage(this, msg);
  }
}

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || String(req.headers.upgrade).toLowerCase() !== 'websocket') {
    socket.write('HTTP/1.1 400 Bad Request\r\n\r\n'); socket.destroy(); return;
  }
  const accept = crypto.createHash('sha1').update(key + WS_GUID).digest('base64');
  socket.write(
    'HTTP/1.1 101 Switching Protocols\r\n' +
    'Upgrade: websocket\r\n' +
    'Connection: Upgrade\r\n' +
    'Sec-WebSocket-Accept: ' + accept + '\r\n\r\n'
  );
  const c = new Conn(socket);
  conns.set(c.id, c);
  c.send({ t: 'welcome', id: c.id, online: conns.size });
  broadcastOnline();
});

// Render 등 프록시의 유휴 연결 종료 방지 + 죽은 연결 정리
setInterval(() => {
  for (const c of conns.values()) {
    if (!c.alive) { c.close(); continue; }
    c.alive = false;
    c.ping();
  }
}, 20000);

function broadcastOnline() {
  const n = conns.size;
  for (const c of conns.values()) c.send({ t: 'online', n });
}

/* ------------------------- 방 / 매칭 / 승패 ------------------------ */
const CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
function genCode() {
  for (;;) {
    let c = '';
    for (let i = 0; i < 4; i++) c += CODE_CHARS[crypto.randomInt(CODE_CHARS.length)];
    if (!rooms.has(c)) return c;
  }
}

function makeRoom(quick) {
  const r = { code: genCode(), status: 'lobby', quick: !!quick, players: [], ready: new Set(), wins: {} };
  rooms.set(r.code, r);
  return r;
}

function roomInfo(r) {
  return {
    t: 'room', code: r.code, status: r.status, quick: r.quick,
    players: r.players.map((p) => ({ id: p.id, name: p.name, ready: r.ready.has(p.id), wins: r.wins[p.id] || 0 })),
  };
}
function broadcastRoom(r) { const m = roomInfo(r); r.players.forEach((p) => p.send(m)); }
function other(r, p) { return r.players.find((x) => x.id !== p.id) || null; }

function startGame(r) {
  if (r.status !== 'lobby' || r.players.length < 2) return;
  r.status = 'playing';
  r.ready.clear();
  const seed = crypto.randomInt(1, 2147483647);
  r.players.forEach((p) => p.send({ t: 'start', seed }));
  broadcastRoom(r);
}

function endGame(r, winner, reason) {
  if (r.status !== 'playing') return;
  r.status = 'lobby';
  r.ready.clear();
  if (winner) r.wins[winner.id] = (r.wins[winner.id] || 0) + 1;
  r.players.forEach((p) => p.send({ t: 'over', winner: winner ? winner.id : null, reason }));
  broadcastRoom(r);
}

function leaveAll(p) {
  waiting = waiting.filter((x) => x.id !== p.id);
  const r = p.room;
  if (!r) return;
  const opp = other(r, p);
  // 나가는 사람을 먼저 방에서 빼야, 이후 알림이 나가는 사람에게 가지 않는다
  r.players = r.players.filter((x) => x.id !== p.id);
  r.ready.delete(p.id);
  p.room = null;
  if (r.status === 'playing' && opp) endGame(r, opp, 'opp_left');
  if (r.players.length === 0) { rooms.delete(r.code); return; }
  r.status = 'lobby';
  r.players.forEach((x) => x.send({ t: 'opp_left' }));
  broadcastRoom(r);
}

function joinRoom(r, p) {
  r.players.push(p);
  p.room = r;
  broadcastRoom(r);
}

function cleanName(s) {
  const n = String(s == null ? '' : s).replace(/[<>&"'`\u0000-\u001f]/g, '').trim().slice(0, 12);
  return n || null;
}

function handleMessage(p, m) {
  switch (m.t) {
    case 'hello': {
      const n = cleanName(m.name);
      if (n) p.name = n;
      if (p.room) broadcastRoom(p.room);
      break;
    }
    case 'create': {
      leaveAll(p);
      const r = makeRoom(false);
      joinRoom(r, p);
      break;
    }
    case 'join': {
      const code = String(m.code || '').toUpperCase().trim();
      const r = rooms.get(code);
      if (!r) return p.send({ t: 'error', msg: '해당 코드의 방을 찾을 수 없어요.' });
      if (r.players.length >= 2) return p.send({ t: 'error', msg: '방이 가득 찼어요.' });
      if (r.status === 'playing') return p.send({ t: 'error', msg: '이미 게임이 진행 중이에요.' });
      leaveAll(p);
      joinRoom(r, p);
      break;
    }
    case 'quick': {
      leaveAll(p);
      const q = waiting.shift();
      if (q && !q.closed) {
        const r = makeRoom(true);
        joinRoom(r, q);
        joinRoom(r, p);
        setTimeout(() => {
          if (rooms.get(r.code) === r && r.players.length === 2) startGame(r);
        }, 2000);
      } else {
        waiting.push(p);
        p.send({ t: 'queue' });
      }
      break;
    }
    case 'leave': {
      leaveAll(p);
      p.send({ t: 'left' });
      break;
    }
    case 'ready': {
      const r = p.room;
      if (!r || r.status !== 'lobby') return;
      if (m.v) r.ready.add(p.id); else r.ready.delete(p.id);
      broadcastRoom(r);
      if (r.players.length === 2 && r.players.every((x) => r.ready.has(x.id))) startGame(r);
      break;
    }
    case 'state': {
      const r = p.room;
      if (!r) return;
      const o = other(r, p);
      if (!o) return;
      o.send({ t: 'state', b: String(m.b || '').slice(0, 200), p: m.p | 0, s: m.s | 0, l: m.l | 0, a: Array.isArray(m.a) ? m.a.slice(0, 24).map((x) => String(x).slice(0, 16)) : [] });
      break;
    }
    case 'attack': {
      const r = p.room;
      if (!r || r.status !== 'playing') return;
      const o = other(r, p);
      const n = Math.max(1, Math.min(12, m.n | 0));
      if (o) o.send({ t: 'garbage', n });
      break;
    }
    case 'fx': {
      const r = p.room;
      if (!r || r.status !== 'playing') return;
      if (!['curse', 'accel'].includes(m.k)) return;
      const o = other(r, p);
      if (o) o.send({ t: 'fx', k: m.k });
      break;
    }
    case 'dead': {
      const r = p.room;
      if (!r || r.status !== 'playing') return;
      endGame(r, other(r, p), 'dead');
      break;
    }
    default:
      break;
  }
}

server.listen(PORT, '0.0.0.0', () => {
  console.log('Augment Tetris server listening on :' + PORT);
});
