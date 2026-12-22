const crypto = require('node:crypto');
const fs = require('node:fs');
const http = require('node:http');
const path = require('node:path');
const { WebSocket, WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const HOST = process.env.HOST || '0.0.0.0';
const MAX_PLAYERS = 8;
const ROOM_CODE = /^[A-Z0-9]{4,8}$/;
const rooms = new Map();
const htmlPath = path.join(__dirname, 'Poyraz.html');

const server = http.createServer((request, response) => {
  const pathname = new URL(request.url, 'http://localhost').pathname;
  if (request.method !== 'GET' || (pathname !== '/' && pathname !== '/Poyraz.html')) {
    response.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
    response.end('Tapılmadı');
    return;
  }

  fs.createReadStream(htmlPath)
    .on('error', error => {
      console.error('Oyun faylı oxunmadı:', error);
      if (!response.headersSent) response.writeHead(500);
      response.end('Oyun faylı açıla bilmədi');
    })
    .pipe(response.writeHead(200, {
      'Content-Type': 'text/html; charset=utf-8',
      'Cache-Control': 'no-store'
    }));
});

const sockets = new WebSocketServer({ noServer: true, maxPayload: 4096 });

server.on('upgrade', (request, socket, head) => {
  if (new URL(request.url, 'http://localhost').pathname !== '/multiplayer') {
    socket.destroy();
    return;
  }
  sockets.handleUpgrade(request, socket, head, client => sockets.emit('connection', client));
});

function send(client, message) {
  if (client.readyState === WebSocket.OPEN) client.send(JSON.stringify(message));
}

function broadcast(room, message) {
  for (const client of room.clients) send(client, message);
}

function publishPlayers(room) {
  broadcast(room, {
    type: 'players',
    players: [...room.clients].map(client => ({
      id: client.playerId,
      name: client.playerName,
      state: client.playerState
    }))
  });
}

function validState(state) {
  const keys = ['x', 'y', 'z', 'yaw', 'pitch', 'roll', 'speed', 'phase', 'wing', 'fold', 'fire'];
  return state && typeof state === 'object' &&
    keys.every(key => Number.isFinite(state[key])) &&
    Math.abs(state.x) <= 100000 && Math.abs(state.y) <= 100000 &&
    Math.abs(state.z) <= 100000 && state.speed >= 0 && state.speed <= 150;
}

sockets.on('connection', client => {
  client.isAlive = true;
  client.on('pong', () => { client.isAlive = true; });

  client.on('message', raw => {
    let message;
    try {
      message = JSON.parse(raw.toString());
    } catch {
      client.close(1007, 'Yanlış mesaj formatı');
      return;
    }

    if (!client.room) {
      if (!message || !['create', 'join'].includes(message.type) || typeof message.room !== 'string') {
        send(client, { type: 'error', message: 'Otağa qoşulma məlumatı yanlışdır.' });
        return;
      }

      const code = message.room.trim().toUpperCase();
      if (!ROOM_CODE.test(code)) {
        send(client, { type: 'error', message: 'Otaq kodu 4–8 hərf və ya rəqəm olmalıdır.' });
        return;
      }

      let room = rooms.get(code);
      if (message.type === 'create' && room) {
        send(client, { type: 'error', message: 'Bu otaq kodu artıq istifadə olunur.' });
        return;
      }
      if (!room) {
        if (message.type !== 'create') {
          send(client, { type: 'error', message: 'Bu kodla aktiv otaq tapılmadı.' });
          return;
        }
        room = { clients: new Set(), candles: new Set() };
        rooms.set(code, room);
      }
      if (room.clients.size >= MAX_PLAYERS) {
        send(client, { type: 'error', message: 'Bu otaq doludur (ən çox 8 oyunçu).' });
        return;
      }

      client.room = room;
      client.playerId = crypto.randomUUID();
      client.playerName = typeof message.name === 'string'
        ? message.name.trim().replace(/[<>]/g, '').slice(0, 20) || 'Əjdaha'
        : 'Əjdaha';
      client.playerState = null;
      client.roomCode = code;
      client.lastStateAt = 0;
      room.clients.add(client);
      send(client, {
        type: 'joined',
        id: client.playerId,
        room: code,
        candles: [...room.candles],
        players: [...room.clients].map(player => ({
          id: player.playerId,
          name: player.playerName,
          state: player.playerState
        }))
      });
      publishPlayers(room);
      return;
    }

    const room = client.room;
    if (message && message.type === 'state') {
      const now = Date.now();
      if (now - client.lastStateAt < 70 || !validState(message.state)) return;
      client.lastStateAt = now;
      client.playerState = message.state;
      for (const player of room.clients) {
        if (player !== client) send(player, {
          type: 'state',
          id: client.playerId,
          state: client.playerState
        });
      }
    } else if (message && message.type === 'lamp' &&
        Number.isInteger(message.index) && message.index >= 0 && message.index < 7) {
      if (room.candles.has(message.index)) return;
      room.candles.add(message.index);
      broadcast(room, { type: 'lamp', index: message.index });
    }
  });

  client.on('close', () => {
    if (!client.room) return;
    const room = client.room;
    room.clients.delete(client);
    if (room.clients.size === 0) rooms.delete(client.roomCode);
    else publishPlayers(room);
  });
});

const heartbeat = setInterval(() => {
  for (const client of sockets.clients) {
    if (!client.isAlive) {
      client.terminate();
      continue;
    }
    client.isAlive = false;
    client.ping();
  }
}, 30000);

server.on('close', () => clearInterval(heartbeat));
if (require.main === module) {
  server.listen(PORT, HOST, () => {
    console.log(`Poyraz serveri işləyir: http://localhost:${PORT}`);
  });
}

module.exports = { server, sockets, rooms };
