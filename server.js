/**
 * ECHO 100 — Signaling Server
 *
 * Stateless WebRTC signaling. Frequency string = room key.
 * Max 2 peers per room. Relays SDP + ICE, nothing stored.
 *
 * Message types (JSON):
 *   client → server : { type: "join",    frequency: "495.000" }
 *   server → client : { type: "joined",  peerCount: 1|2 }
 *   server → client : { type: "create_offer" }          (sent to peer 1 when peer 2 joins)
 *   server → client : { type: "room_full" }
 *   client → server : { type: "offer",   sdp: "..." }   (relayed to other peer)
 *   client → server : { type: "answer",  sdp: "..." }   (relayed to other peer)
 *   client → server : { type: "ice",     candidate: {} } (relayed to other peer)
 *   server → client : { type: "peer_left" }
 */

'use strict';

const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;

// rooms: frequency → WebSocket[]  (max 2 entries)
const rooms = new Map();

const wss = new WebSocketServer({ port: PORT });

wss.on('connection', ws => {
  let freq = null;

  const peer = () => {
    const room = rooms.get(freq);
    if (!room) return null;
    return room.find(p => p !== ws && p.readyState === ws.OPEN) ?? null;
  };

  const send = (socket, obj) => {
    if (socket.readyState === socket.OPEN) {
      socket.send(JSON.stringify(obj));
    }
  };

  ws.on('message', raw => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    switch (msg.type) {
      case 'join': {
        freq = String(msg.frequency).trim();
        if (!rooms.has(freq)) rooms.set(freq, []);
        const room = rooms.get(freq);

        if (room.length >= 2) {
          send(ws, { type: 'room_full' });
          return;
        }

        room.push(ws);
        send(ws, { type: 'joined', peerCount: room.length });

        if (room.length === 2) {
          // First peer creates the offer
          send(room[0], { type: 'create_offer' });
        }
        break;
      }

      case 'offer':
      case 'answer':
      case 'ice': {
        const other = peer();
        if (other) other.send(raw.toString());
        break;
      }
    }
  });

  ws.on('close', () => {
    if (!freq || !rooms.has(freq)) return;
    const remaining = rooms.get(freq).filter(p => p !== ws);
    if (remaining.length === 0) {
      rooms.delete(freq);
    } else {
      rooms.set(freq, remaining);
      send(remaining[0], { type: 'peer_left' });
    }
  });

  ws.on('error', () => ws.terminate());
});

console.log(`ECHO 100 signaling server listening on port ${PORT}`);
