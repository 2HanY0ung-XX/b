
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const ROOT = __dirname;
const INDEX_FILE = path.join(ROOT, 'index.html');
const DATA_FILE = path.join(ROOT, 'rooms.json');
const NAME_RE = /^[a-z][a-z0-9-]{1,15}$/;
const rooms = new Map();
const clients = new Map();
const MAX_PLAYERS = 30;

function clean(value, max) {
  return String(value == null ? '' : value)
    .replace(/[\u0000-\u001f\u007f]/g, '')
    .trim().slice(0, max);
}

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(room, data, except = null) {
  for (const ws of room.players.values()) {
    if (ws !== except) send(ws, data);
  }
}

function saveRooms() {
  try {
    const data = { __v: 2 };
    for (const [name, room] of rooms) {
      data[name] = {
        key: room.key,
        edits: room.edits
      };
    }
    fs.writeFileSync(DATA_FILE, JSON.stringify(data), 'utf8');
  } catch (err) {
    console.error('[저장 오류]', err.message);
  }
}

function loadRooms() {
  try {
    if (!fs.existsSync(DATA_FILE)) return;

    const data = JSON.parse(
      fs.readFileSync(DATA_FILE, 'utf8')
    );

    for (const [name, saved] of Object.entries(data)) {
      if (!NAME_RE.test(name) || !saved || typeof saved !== 'object') {
        continue;
      }

      rooms.set(name, {
        name,
        key: typeof saved.key === 'string' ? saved.key : '',
        // 월드 구조가 바뀌었으므로(v2) 예전 블록 편집 기록은 버려요
        edits: data.__v === 2 && saved.edits && typeof saved.edits === 'object'
          ? saved.edits : {},
        players: new Map()
      });
    }
  } catch (err) {
    console.error('[저장 데이터 읽기 실패]', err.message);
  }
}

function playerList(room, except) {
  const result = [];

  for (const [id, ws] of room.players) {
    if (ws === except) continue;

    result.push({
      id,
      n: ws.playerName,
      x: ws.x || 0,
      y: ws.y || 0,
      z: ws.z || 0,
      yaw: ws.yaw || 0,
      m: ws.money || 0
    });
  }

  return result;
}

function removeClient(ws) {
  const info = clients.get(ws);
  if (!info) return;

  clients.delete(ws);
  info.room.players.delete(info.id);

  broadcast(info.room, {
    t: 'leave',
    id: info.id
  });

  saveRooms();
}

function serve(req, res) {
  const url = new URL(
    req.url,
    'http://' + (req.headers.host || 'localhost')
  );

  if (url.pathname === '/health' || url.pathname === '/healthz') {
    res.writeHead(200, {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'no-store'
    });

    return res.end(JSON.stringify({
      ok: true,
      service: '도시 곡괭이 멀티플레이 서버',
      rooms: rooms.size,
      players: clients.size
    }));
  }

  let pathname;

  try {
    pathname = decodeURIComponent(url.pathname);
  } catch {
    res.writeHead(400);
    return res.end('잘못된 주소입니다.');
  }

  if (pathname === '/') pathname = '/index.html';

  const file = path.resolve(ROOT, '.' + pathname);

  if (!file.startsWith(ROOT + path.sep) && file !== INDEX_FILE) {
    res.writeHead(403);
    return res.end('Forbidden');
  }

  fs.readFile(file, (err, data) => {
    if (err) {
      res.writeHead(
        pathname === '/index.html' ? 500 : 404,
        { 'content-type': 'text/plain; charset=utf-8' }
      );

      return res.end(
        pathname === '/index.html'
          ? 'index.html 파일을 server.js와 같은 폴더에 넣어주세요.'
          : '파일을 찾을 수 없습니다.'
      );
    }

    const ext = path.extname(file).toLowerCase();

    const types = {
      '.html': 'text/html; charset=utf-8',
      '.js': 'text/javascript; charset=utf-8',
      '.css': 'text/css; charset=utf-8',
      '.json': 'application/json; charset=utf-8',
      '.png': 'image/png',
      '.jpg': 'image/jpeg',
      '.jpeg': 'image/jpeg',
      '.svg': 'image/svg+xml',
      '.ico': 'image/x-icon',
      '.mp3': 'audio/mpeg',
      '.wav': 'audio/wav',
      '.ogg': 'audio/ogg',
      '.webp': 'image/webp'
    };

    res.writeHead(200, {
      'content-type': types[ext] || 'application/octet-stream',
      'cache-control': ext === '.html'
        ? 'no-cache'
        : 'public, max-age=3600'
    });

    res.end(data);
  });
}

loadRooms();

const server = http.createServer(serve);

const wss = new WebSocketServer({
  server,
  maxPayload: 16 * 1024
});

wss.on('connection', ws => {
  ws.isAlive = true;
  ws.lastChat = 0;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', raw => {
    let m;

    try {
      m = JSON.parse(raw.toString());
    } catch {
      return send(ws, {
        t: 'err',
        m: '잘못된 데이터입니다.'
      });
    }

    if (!m || typeof m !== 'object' || Array.isArray(m)) {
      return;
    }

    const info = clients.get(ws);

    // 서버 만들기 / 입장
    if (!info) {
      if (m.t !== 'create' && m.t !== 'join') {
        return send(ws, {
          t: 'err',
          m: '먼저 서버를 만들거나 입장해 주세요.'
        });
      }

      const name = clean(m.name, 16).toLowerCase();
      const nick = clean(m.nick, 12) || 'Player';

      if (!NAME_RE.test(name)) {
        return send(ws, {
          t: 'err',
          m: '서버 이름은 영문 소문자로 시작하는 2~16자여야 합니다.'
        });
      }

      let room = rooms.get(name);
      let admin = false;

      if (m.t === 'create') {
        if (room && room.players.size > 0) {
          return send(ws, {
            t: 'err',
            m: '이미 사용 중인 서버 이름입니다.'
          });
        }

        const key = clean(m.key, 128) ||
          crypto.randomBytes(16).toString('hex');

        if (!room) {
          room = {
            name,
            key,
            edits: {},
            players: new Map()
          };

          rooms.set(name, room);
        } else {
          room.key = key;
        }

        admin = true;
      } else {
        if (!room) {
          return send(ws, {
            t: 'err',
            m: '해당 서버가 없어요. 서버 이름을 확인하거나 새 서버를 만들어 주세요.'
          });
        }

        admin = !!(
          room.key &&
          clean(m.key, 128) === room.key
        );
      }

      if (room.players.size >= MAX_PLAYERS) {
        return send(ws, {
          t: 'err',
          m: '서버 인원이 가득 찼어요.'
        });
      }

      const id = crypto.randomBytes(8).toString('hex');

      ws.playerName = nick;
      ws.x = 0;
      ws.y = 0;
      ws.z = 0;
      ws.yaw = 0;
      ws.money = 0;

      clients.set(ws, {
        id,
        room,
        admin
      });

      room.players.set(id, ws);

      send(ws, {
        t: 'ok',
        id,
        admin,
        edits: room.edits,
        players: playerList(room, ws)
      });

      broadcast(room, {
        t: 'join',
        id,
        n: nick,
        x: 0,
        y: 0,
        z: 0,
        yaw: 0,
        m: 0
      }, ws);

      console.log(
        '[입장]',
        name,
        '/',
        nick,
        '(' + room.players.size + '명)'
      );

      return;
    }

    const { room, id, admin } = info;
    const target = room.players.get(clean(m.to, 32));

    switch (m.t) {
      case 'chat': {
        const now = Date.now();

        if (now - ws.lastChat < 500) return;
        ws.lastChat = now;

        const text = clean(m.text, 120);

        if (text) {
          broadcast(room, {
            t: 'chat',
            id,
            n: ws.playerName,
            text
          });
        }

        break;
      }

      case 'pos': {
        const x = Number(m.x);
        const y = Number(m.y);
        const z = Number(m.z);
        const yaw = Number(m.yaw);

        if (![x, y, z, yaw].every(Number.isFinite)) return;

        ws.x = Math.max(-100000, Math.min(100000, x));
        ws.y = Math.max(-10000, Math.min(10000, y));
        ws.z = Math.max(-100000, Math.min(100000, z));
        ws.yaw = yaw;

        const money = Number(m.m);

        if (Number.isFinite(money)) {
          ws.money = Math.max(
            0,
            Math.min(1e9, Math.floor(money))
          );
        }

        broadcast(room, {
          t: 'pos',
          id,
          x: ws.x,
          y: ws.y,
          z: ws.z,
          yaw,
          s: m.s ? 1 : 0,
          m: ws.money
        }, ws);

        break;
      }

      case 'block': {
        const k = Number(m.k);
        const v = Number(m.v);

        if (
          !Number.isSafeInteger(k) ||
          !Number.isInteger(v) ||
          v < -1 ||
          v > 8
        ) return;

        room.edits[k] = v;

        broadcast(room, {
          t: 'block',
          k,
          v
        });

        saveRooms();
        break;
      }

      case 'loot': {
        const i = Number(m.i);

        if (Number.isInteger(i) && i >= 0 && i <= 100000) {
          broadcast(room, { t: 'loot', i });
        }

        break;
      }

      case 'nd': {
        const i = Number(m.i);
        const d = Number(m.d);

        if (Number.isInteger(i) && Number.isFinite(d)) {
          broadcast(room, {
            t: 'nd',
            i,
            d: Math.max(0, Math.min(20, d))
          }, ws);
        }

        break;
      }

      case 'npc': {
        const i = Number(m.i);

        if (Number.isInteger(i)) {
          broadcast(room, { t: 'npc', i }, ws);
        }

        break;
      }

      case 'hit': {
        if (target && target !== ws) {
          send(target, {
            t: 'hit',
            from: id,
            ms: Math.max(
              0,
              Math.min(15000, Number(m.ms) || 0)
            )
          });
        }

        break;
      }

      case 'give': {
        if (target && target !== ws) {
          const amt = Math.max(
            0,
            Math.min(1e7, Math.floor(Number(m.amt) || 0))
          );

          if (amt) {
            send(target, {
              t: 'give',
              from: id,
              amt
            });
          }
        }

        break;
      }

      case 'adm': {
        if (!admin) {
          return send(ws, {
            t: 'err',
            m: '관리자 권한이 필요합니다.'
          });
        }

        if (!target || target === ws) return;

        if (m.a === 'tp') {
          const x = Number(m.x);
          const y = Number(m.y);
          const z = Number(m.z);

          if ([x, y, z].every(Number.isFinite)) {
            send(target, { t: 'tp', x, y, z });
          }
        } else if (m.a === 'give') {
          const amt = Math.max(
            0,
            Math.min(1e7, Math.floor(Number(m.amt) || 0))
          );

          if (amt) send(target, { t: 'agive', amt });
        } else if (m.a === 'kick') {
          send(target, { t: 'kicked' });
          target.close(4001, 'Kicked by room admin');
        } else if (m.a === 'stun') {
          send(target, {
            t: 'astun',
            ms: Math.max(
              0,
              Math.min(30000, Number(m.ms) || 3000)
            )
          });
        } else if (m.a === 'say') {
          broadcast(room, {
            t: 'say',
            text: clean(m.text, 80)
          });
        }

        break;
      }

      default:
        break;
    }
  });

  ws.on('close', () => removeClient(ws));

  ws.on('error', err => {
    console.error('[WebSocket 오류]', err.message);
  });
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }

    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

server.listen(PORT, '0.0.0.0', () => {
  console.log(
    '도시 곡괭이 게임 + 멀티플레이 서버 실행 중: 포트 ' + PORT
  );
});

function shutdown() {
  clearInterval(heartbeat);
  saveRooms();

  server.close(() => process.exit(0));

  setTimeout(() => process.exit(0), 5000).unref();
}

process.on('SIGTERM', shutdown);
process.on('SIGINT', shutdown);
