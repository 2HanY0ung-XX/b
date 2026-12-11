
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const DATA_FILE = path.join(__dirname, 'rooms.json');
const NAME = /^[a-z][a-z0-9-]{1,15}$/;

const hash = value =>
  crypto.createHash('sha256')
    .update(String(value))
    .digest('hex');

let rooms = {};
const live = {};
let dirty = false;

try {
  rooms = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
} catch {
  rooms = {};
}

const server = http.createServer((req, res) => {
  if (req.url === '/' || req.url === '/health') {
    res.writeHead(200, {
      'Content-Type': 'text/plain; charset=utf-8'
    });
    return res.end('도시 곡괭이 멀티플레이 서버 실행 중');
  }

  res.writeHead(404);
  res.end('Not Found');
});

const wss = new WebSocketServer({
  server,
  maxPayload: 4096
});

function send(ws, data) {
  if (ws.readyState === 1) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(room, data, except = null) {
  for (const player of room.players.values()) {
    if (player.ws !== except) {
      send(player.ws, data);
    }
  }
}

function safeNumber(value) {
  return typeof value === 'number' && Number.isFinite(value)
    ? Math.round(value * 100) / 100
    : null;
}

wss.on('connection', ws => {
  ws.id = crypto.randomBytes(4).toString('hex');
  ws.room = null;
  ws.alive = true;
  ws.msgCount = 0;
  ws.lastChatAt = 0;

  ws.on('pong', () => {
    ws.alive = true;
  });

  const rateInterval = setInterval(() => {
    ws.msgCount = 0;
  }, 1000);

  ws.on('message', raw => {
    if (++ws.msgCount > 60) return;

    let m;

    try {
      m = JSON.parse(raw);
    } catch {
      return;
    }

    if (!m || typeof m !== 'object') return;

    // 서버 생성 및 입장
    if (!ws.room) {
      if (m.t !== 'create' && m.t !== 'join') return;

      const name = String(m.name || '');

      if (!NAME.test(name)) {
        return send(ws, {
          t: 'err',
          m: '서버 이름이 올바르지 않습니다.'
        });
      }

      if (m.t === 'create') {
        if (rooms[name]) {
          return send(ws, {
            t: 'err',
            m: '이미 존재하는 서버입니다.'
          });
        }

        rooms[name] = {
          edits: {},
          created: Date.now(),
          kh: m.key
            ? hash(String(m.key).slice(0, 64))
            : ''
        };

        dirty = true;
      } else if (!rooms[name]) {
        return send(ws, {
          t: 'err',
          m: '서버를 찾을 수 없습니다.'
        });
      }

      ws.admin =
        m.t === 'create' ||
        (
          !!m.key &&
          !!rooms[name].kh &&
          hash(String(m.key).slice(0, 64)) === rooms[name].kh
        );

      const room = live[name] || (live[name] = {
        name,
        players: new Map()
      });

      if (room.players.size >= 20) {
        return send(ws, {
          t: 'err',
          m: '서버 인원이 가득 찼습니다.'
        });
      }

      const nick = String(m.nick || 'Player')
        .replace(/[\u0000-\u001f<>]/g, '')
        .slice(0, 12) || 'Player';

      const player = {
        ws,
        id: ws.id,
        n: nick,
        x: null,
        y: null,
        z: null,
        yaw: 0,
        s: 0,
        m: 0
      };

      send(ws, {
        t: 'ok',
        admin: !!ws.admin,
        id: ws.id,
        edits: rooms[name].edits,
        players: [...room.players.values()].map(p => ({
          id: p.id,
          n: p.n,
          x: p.x,
          y: p.y,
          z: p.z,
          yaw: p.yaw,
          s: p.s,
          m: p.m
        }))
      });

      broadcast(room, {
        t: 'join',
        id: ws.id,
        n: nick
      });

      room.players.set(ws.id, player);
      ws.room = room;

      return;
    }

    const room = ws.room;
    const me = room.players.get(ws.id);

    if (!me) return;

    // 실시간 채팅
    if (m.t === 'chat') {
      const now = Date.now();

      if (now - ws.lastChatAt < 500) return;

      ws.lastChatAt = now;

      const text = String(m.text || '')
        .replace(/[\u0000-\u001f\u007f]/g, '')
        .trim()
        .slice(0, 120);

      if (!text) return;

      broadcast(room, {
        t: 'chat',
        id: ws.id,
        n: me.n,
        text
      });
    }

    // 위치 동기화
    else if (m.t === 'pos') {
      const x = safeNumber(m.x);
      const y = safeNumber(m.y);
      const z = safeNumber(m.z);
      const yaw = safeNumber(m.yaw);

      if (x === null || y === null || z === null || yaw === null) {
        return;
      }

      const s = m.s ? 1 : 0;
      const money = Math.max(
        0,
        Math.min(1e12, Math.floor(+m.m || 0))
      );

      Object.assign(me, {
        x, y, z, yaw,
        s,
        m: money
      });

      broadcast(room, {
        t: 'pos',
        id: ws.id,
        x, y, z, yaw,
        s,
        m: money
      }, ws);
    }

    // 블록 변경
    else if (m.t === 'block') {
      const k = m.k;

      if (
        !Number.isInteger(k) ||
        !Number.isInteger(m.v) ||
        m.v < -1 ||
        m.v > 8
      ) return;

      const y = Math.floor(k / 16384);
      const x = k % 128;
      const z = Math.floor(k / 128) % 128;

      if (y < 1 || y > 40 || x >= 64 || z >= 64) return;

      rooms[room.name].edits[k] = m.v;
      dirty = true;

      broadcast(room, {
        t: 'block',
        k,
        v: m.v
      }, ws);
    }

    // 아이템 획득
    else if (m.t === 'loot') {
      const i = m.i;

      if (!Number.isInteger(i) || i < 0 || i > 2000) return;

      rooms[room.name].edits[-(i + 1)] = 1;
      dirty = true;

      broadcast(room, {
        t: 'loot',
        i
      }, ws);
    }

    // NPC 이벤트
    else if (m.t === 'nd' || m.t === 'npc') {
      const i = m.i;

      if (!Number.isInteger(i) || i < 0 || i > 500) return;

      broadcast(room, {
        t: m.t,
        i,
        d: Math.max(0, Math.min(20, +m.d || 0))
      }, ws);
    }

    // 관리자 기능
    else if (m.t === 'adm') {
      if (!ws.admin) return;

      const target = room.players.get(String(m.to));

      if (m.a === 'say') {
        broadcast(room, {
          t: 'say',
          text: String(m.text || '').slice(0, 80)
        });
        return;
      }

      if (!target || target.id === ws.id) return;

      if (m.a === 'kick') {
        send(target.ws, { t: 'kicked' });
        setTimeout(() => target.ws.close(), 150);
      }

      else if (m.a === 'stun') {
        send(target.ws, {
          t: 'astun',
          ms: Math.max(500, Math.min(30000, +m.ms || 0))
        });
      }

      else if (m.a === 'tp') {
        const x = safeNumber(m.x);
        const y = safeNumber(m.y);
        const z = safeNumber(m.z);

        if (x === null || y === null || z === null) return;

        send(target.ws, {
          t: 'tp',
          x, y, z
        });
      }

      else if (m.a === 'give') {
        send(target.ws, {
          t: 'agive',
          amt: Math.max(0, Math.min(1e7, Math.floor(+m.amt || 0)))
        });
      }
    }

    // 공격 이벤트
    else if (m.t === 'hit') {
      const target = room.players.get(String(m.to));
      const ms = Math.max(0, Math.min(15000, Math.floor(+m.ms || 0)));

      if (target && target.id !== ws.id && ms > 0) {
        send(target.ws, {
          t: 'hit',
          from: ws.id,
          ms
        });
      }
    }

    // 아이템 전달
    else if (m.t === 'give') {
      const target = room.players.get(String(m.to));
      const amount = Math.max(0, Math.min(1e7, Math.floor(+m.amt || 0)));

      if (target && target.id !== ws.id && amount > 0) {
        send(target.ws, {
          t: 'give',
          from: ws.id,
          amt: amount
        });
      }
    }
  });

  ws.on('close', () => {
    clearInterval(rateInterval);

    const room = ws.room;
    if (!room) return;

    room.players.delete(ws.id);

    broadcast(room, {
      t: 'leave',
      id: ws.id
    });

    if (room.players.size === 0) {
      delete live[room.name];

      if (rooms[room.name]) {
        rooms[room.name].edits = {};
        dirty = true;
      }
    }
  });

  ws.on('error', () => {});
});

// WebSocket 연결 유지
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) {
      ws.terminate();
      continue;
    }

    ws.alive = false;
    ws.ping();
  }
}, 30000);

// 데이터 저장
const saveInterval = setInterval(() => {
  if (!dirty) return;

  dirty = false;

  fs.writeFile(DATA_FILE, JSON.stringify(rooms), err => {
    if (err) {
      dirty = true;
      console.error('데이터 저장 오류:', err);
    }
  });
}, 5000);

// 종료 처리
function shutdown() {
  clearInterval(heartbeat);
  clearInterval(saveInterval);

  try {
    fs.writeFileSync(DATA_FILE, JSON.stringify(rooms));
  } catch (err) {
    console.error(err);
  }

  wss.close();
  server.close(() => process.exit(0));

  setTimeout(() => process.exit(0), 3000).unref();
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

server.listen(PORT, () => {
  console.log('도시 곡괭이 서버 실행 중');
  console.log(`포트: ${PORT}`);
});
