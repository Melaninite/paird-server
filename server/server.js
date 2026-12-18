const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const wss = new WebSocketServer({ port: PORT });

const rooms = new Map();
const disconnectTimers = new Map();
let nextClientId = 1;

function makeRoomCode() {
  const chars = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789";
  let code = "";
  for (let i = 0; i < 4; i++) {
    code += chars[Math.floor(Math.random() * chars.length)];
  }
  return rooms.has(code) ? makeRoomCode() : code;
}

function createShuffledDeck() {
  const deck = [];
  for (let cardType = 0; cardType <= 4; cardType++) {
    for (let i = 0; i < 4; i++) deck.push(cardType);
  }
  deck.push(5, 5);
  for (let i = deck.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [deck[i], deck[j]] = [deck[j], deck[i]];
  }
  return deck;
}

function send(ws, payload) {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(payload));
}

function broadcastRoom(room, payload, excludeId = -1) {
  for (const [cid, ws] of room.clients.entries()) {
    if (cid !== excludeId && ws && ws.readyState === 1) {
      ws.send(JSON.stringify(payload));
    }
  }
}

function syncLobby(room) {
  const list = [];
  let seat = 0;
  for (const [cid, p] of room.players.entries()) {
    list.push({
      id: cid,
      name: p.name,
      rank_tier: p.rank_tier,
      ready: p.ready,
      seat: seat++,
      is_host: cid === room.hostId
    });
  }
  broadcastRoom(room, {
    type: "lobby_state",
    code: room.code,
    is_private: room.isPrivate,
    is_ranked: room.isPrivate ? false : room.isRanked,
    max_players: room.maxPlayers,
    players: list
  });
}

function startNewRound(room) {
  if (room.laggingClients && room.laggingClients.size > 0) {
    room.pendingNextRound = true;
    return;
  }
  room.pendingNextRound = false;
  room.deck = createShuffledDeck();
  room.wagers.clear();
  room.swaps.clear();
  room.hands.clear();

  const dealtHands = {};
  for (const cid of room.clients.keys()) {
    const hand = [room.deck.pop(), room.deck.pop(), room.deck.pop(), room.deck.pop(), room.deck.pop()];
    room.hands.set(cid, hand);
    dealtHands[cid] = hand;
  }
  broadcastRoom(room, { type: "round_dealt", hands: dealtHands });
}

function checkPendingRoundResolution(room) {
  if (room.laggingClients && room.laggingClients.size > 0) return;
  const activeCount = room.clients.size;
  if (activeCount < 2) return;

  if (room.wagers.size >= activeCount && room.swaps.size === 0) {
    const allWagers = {};
    for (const [cid, amt] of room.wagers.entries()) allWagers[cid] = amt;
    broadcastRoom(room, { type: "game_action", action: "all_wagers_locked", sender_id: 0, payload: { wagers: allWagers } });
  } else if (room.swaps.size >= activeCount) {
    const allHands = {};
    const allSwaps = {};
    for (const [cid, h] of room.hands.entries()) allHands[cid] = h;
    for (const [cid, s] of room.swaps.entries()) allSwaps[cid] = s;
    broadcastRoom(room, { type: "game_action", action: "all_swaps_resolved", sender_id: 0, payload: { hands: allHands, swaps: allSwaps } });
  }
}

function finalizePlayerRemoval(clientId, reason = "quit") {
  if (disconnectTimers.has(clientId)) {
    clearTimeout(disconnectTimers.get(clientId));
    disconnectTimers.delete(clientId);
  }

  for (const [code, room] of rooms.entries()) {
    if (!room.clients.has(clientId)) continue;

    const leaverName = room.players.get(clientId)?.name || "Player";
    if (room.laggingClients) room.laggingClients.delete(clientId);
    room.clients.delete(clientId);
    room.players.delete(clientId);
    room.wagers.delete(clientId);
    room.swaps.delete(clientId);
    room.hands.delete(clientId);

    if (room.clients.size === 0) {
      rooms.delete(code);
      break;
    }

    if (room.hostId === clientId) {
      room.hostId = room.clients.keys().next().value;
    }

    if (!room.started) {
      syncLobby(room);
    } else if (room.clients.size === 1) {
      const winnerId = room.clients.keys().next().value;
      room.started = false;
      room.pendingNextRound = false;
      broadcastRoom(room, {
        type: "match_forfeit_win",
        winner_id: winnerId,
        leaver_name: leaverName,
        reason,
        is_ranked: room.isPrivate ? false : room.isRanked,
        initial_players: room.initialPlayers || 2
      });
    } else {
      room.maxPlayers = room.clients.size;
      broadcastRoom(room, {
        type: "player_forfeited",
        client_id: clientId,
        leaver_name: leaverName,
        remaining_count: room.clients.size,
        reason
      });
      if (room.pendingNextRound) {
        startNewRound(room);
      } else {
        checkPendingRoundResolution(room);
      }
    }
    break;
  }
}
wss.on("connection", (ws) => {
  const clientId = nextClientId++;
  send(ws, { type: "welcome", client_id: clientId });

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    if (msg.type === "ping") {
      return send(ws, { type: "pong" });
    }

    if (msg.type === "quick_match") {
      finalizePlayerRemoval(clientId, "quit");
      const maxP = Math.min(4, Math.max(2, Number(msg.max_players) || 2));
      const isRanked = Boolean(msg.is_ranked);

      let joinedRoom = null;
      for (const room of rooms.values()) {
        if (!room.isPrivate && room.maxPlayers === maxP && room.isRanked === isRanked && room.clients.size < room.maxPlayers && !room.started) {
          joinedRoom = room;
          break;
        }
      }

      if (!joinedRoom) {
        const code = makeRoomCode();
        joinedRoom = {
          code, isPrivate: false, isRanked, maxPlayers: maxP, initialPlayers: maxP, hostId: clientId, started: false, pendingNextRound: false,
          clients: new Map(), players: new Map(), wagers: new Map(), swaps: new Map(), hands: new Map(), laggingClients: new Set(), deck: []
        };
        rooms.set(code, joinedRoom);
      }

      joinedRoom.clients.set(clientId, ws);
      joinedRoom.players.set(clientId, {
        name: String(msg.name || "Player").slice(0, 16),
        rank_tier: String(msg.rank_tier || "BRONZE"),
        ready: true
      });
      syncLobby(joinedRoom);

      if (joinedRoom.clients.size >= joinedRoom.maxPlayers) {
        joinedRoom.started = true;
        joinedRoom.initialPlayers = joinedRoom.clients.size;
        broadcastRoom(joinedRoom, {
          type: "match_start",
          max_players: joinedRoom.maxPlayers,
          is_ranked: joinedRoom.isRanked,
          is_private: false,
          seed: 1
        });
        startNewRound(joinedRoom);
      }
    }

    else if (msg.type === "create_private") {
      finalizePlayerRemoval(clientId, "quit");
      const maxP = Math.min(4, Math.max(2, Number(msg.max_players) || 2));
      const code = makeRoomCode();
      const room = {
        code, isPrivate: true, isRanked: false, maxPlayers: maxP, initialPlayers: maxP, hostId: clientId, started: false, pendingNextRound: false,
        clients: new Map([[clientId, ws]]),
        players: new Map([[clientId, { name: String(msg.name || "Host").slice(0, 16), rank_tier: String(msg.rank_tier || "BRONZE"), ready: true }]]),
        wagers: new Map(), swaps: new Map(), hands: new Map(), laggingClients: new Set(), deck: []
      };
      rooms.set(code, room);
      syncLobby(room);
    }

    else if (msg.type === "join_private") {
      finalizePlayerRemoval(clientId, "quit");
      const code = String(msg.code || "").trim().toUpperCase().replace("PAIR-", "");
      const room = rooms.get(code);
      if (!room || !room.isPrivate) return send(ws, { type: "error", message: "Room code not found." });
      if (room.clients.size >= room.maxPlayers || room.started) return send(ws, { type: "error", message: "Room is full or already started." });
      room.clients.set(clientId, ws);
      room.players.set(clientId, { name: String(msg.name || "Player").slice(0, 16), rank_tier: String(msg.rank_tier || "BRONZE"), ready: false });
      syncLobby(room);
    }

    else if (msg.type === "toggle_ready") {
      for (const room of rooms.values()) {
        if (room.players.has(clientId)) {
          room.players.get(clientId).ready = !room.players.get(clientId).ready;
          syncLobby(room);
          break;
        }
      }
    }

    else if (msg.type === "host_start") {
      for (const room of rooms.values()) {
        if (room.hostId === clientId && room.clients.size >= 2) {
          room.started = true;
          room.initialPlayers = room.clients.size;
          broadcastRoom(room, {
            type: "match_start",
            max_players: room.clients.size,
            is_ranked: false,
            is_private: room.isPrivate,
            seed: 1
          });
          startNewRound(room);
          break;
        }
      }
    }

    else if (msg.type === "return_to_lobby") {
      for (const room of rooms.values()) {
        if (room.clients.has(clientId)) {
          room.started = false;
          room.pendingNextRound = false;
          room.wagers.clear();
          room.swaps.clear();
          room.hands.clear();
          if (room.laggingClients) room.laggingClients.clear();
          syncLobby(room);
          break;
        }
      }
    }

    else if (msg.type === "next_round") {
      for (const room of rooms.values()) {
        if (room.clients.has(clientId) && room.started) {
          if (room.laggingClients && room.laggingClients.size > 0) {
            room.pendingNextRound = true;
          } else if (room.wagers.size > 0 || room.swaps.size > 0) {
            startNewRound(room);
          }
          break;
        }
      }
    }

    else if (msg.type === "leave_room") {
      finalizePlayerRemoval(clientId, "quit");
    }

    else if (msg.type === "game_action") {
      for (const room of rooms.values()) {
        if (!room.clients.has(clientId)) continue;
        const act = msg.action;
        const pay = msg.payload || {};

        if (act === "taunt") {
          broadcastRoom(room, { type: "game_action", action: "taunt", sender_id: clientId, payload: pay }, clientId);
        } else if (act === "wager") {
          room.wagers.set(clientId, Number(pay.amount) || 0);
          broadcastRoom(room, { type: "game_action", action: "wager_update", sender_id: clientId, payload: { count: room.wagers.size, total: room.clients.size } });
          checkPendingRoundResolution(room);
        } else if (act === "swaps") {
          const indices = Array.isArray(pay.indices) ? pay.indices : [];
          room.swaps.set(clientId, indices);
          const hand = room.hands.get(clientId);
          if (hand && indices.length > 0) {
            for (const idx of indices) room.deck.push(hand[idx]);
            for (let i = room.deck.length - 1; i > 0; i--) {
              const j = Math.floor(Math.random() * (i + 1));
              [room.deck[i], room.deck[j]] = [room.deck[j], room.deck[i]];
            }
            for (const idx of indices) hand[idx] = room.deck.pop();
          }
          broadcastRoom(room, { type: "game_action", action: "swap_update", sender_id: clientId, payload: { count: room.swaps.size, total: room.clients.size } });
          checkPendingRoundResolution(room);
        }
        break;
      }
    }
  });

  ws.on("close", () => {
    for (const room of rooms.values()) {
      if (room.clients.has(clientId)) {
        if (room.started) {
          if (!room.laggingClients) room.laggingClients = new Set();
          room.laggingClients.add(clientId);
          broadcastRoom(room, { type: "peer_lagging", client_id: clientId, is_lagging: true }, clientId);
          const timer = setTimeout(() => finalizePlayerRemoval(clientId, "disconnect"), 10000);
          disconnectTimers.set(clientId, timer);
        } else {
          finalizePlayerRemoval(clientId, "disconnect");
        }
        break;
      }
    }
  });
});

console.log(`PAIR'D Authoritative Multiplayer Server running on port ${PORT}`);
