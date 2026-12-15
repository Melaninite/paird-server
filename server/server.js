const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8080;
const wss = new WebSocketServer({ port: PORT });

const rooms = new Map();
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

function broadcastRoom(room, payload) {
  for (const [cid, ws] of room.clients.entries()) {
    if (ws.readyState === 1) {
      ws.send(JSON.stringify(payload));
    } else {
      room.clients.delete(cid);
      room.players.delete(cid);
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
    is_ranked: room.isRanked,
    max_players: room.maxPlayers,
    players: list
  });
}

function startNewRound(room) {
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
  console.log(`[Room ${room.code}] Dealt new round to ${room.clients.size} players`);
  broadcastRoom(room, { type: "round_dealt", hands: dealtHands });
}

function removeClientFromRoom(clientId) {
  for (const [code, room] of rooms.entries()) {
    if (room.clients.has(clientId)) {
      room.clients.delete(clientId);
      room.players.delete(clientId);
      room.wagers.delete(clientId);
      room.swaps.delete(clientId);
      if (room.clients.size === 0) {
        rooms.delete(code);
      } else {
        if (room.hostId === clientId) room.hostId = room.clients.keys().next().value;
        if (!room.started) syncLobby(room);
        else broadcastRoom(room, { type: "player_left", client_id: clientId });
      }
      break;
    }
  }
}

wss.on("connection", (ws) => {
  const clientId = nextClientId++;
  console.log(`Client #${clientId} connected`);
  send(ws, { type: "welcome", client_id: clientId });

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    if (msg.type === "quick_match") {
      removeClientFromRoom(clientId);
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
          code, isPrivate: false, isRanked, maxPlayers: maxP, hostId: clientId, started: false,
          clients: new Map(), players: new Map(), wagers: new Map(), swaps: new Map(), hands: new Map(), deck: []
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
        broadcastRoom(joinedRoom, { type: "match_start", max_players: joinedRoom.maxPlayers, is_ranked: joinedRoom.isRanked, seed: 1 });
        startNewRound(joinedRoom);
      }
    }

    else if (msg.type === "create_private") {
      removeClientFromRoom(clientId);
      const maxP = Math.min(4, Math.max(2, Number(msg.max_players) || 2));
      const isRanked = Boolean(msg.is_ranked);
      const code = makeRoomCode();
      const room = {
        code, isPrivate: true, isRanked, maxPlayers: maxP, hostId: clientId, started: false,
        clients: new Map([[clientId, ws]]),
        players: new Map([[clientId, { name: String(msg.name || "Host").slice(0, 16), rank_tier: String(msg.rank_tier || "BRONZE"), ready: true }]]),
        wagers: new Map(), swaps: new Map(), hands: new Map(), deck: []
      };
      rooms.set(code, room);
      syncLobby(room);
    }

    else if (msg.type === "join_private") {
      removeClientFromRoom(clientId);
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
          broadcastRoom(room, { type: "match_start", max_players: room.maxPlayers, is_ranked: room.isRanked, seed: 1 });
          startNewRound(room);
          break;
        }
      }
    }

    else if (msg.type === "next_round") {
      for (const room of rooms.values()) {
        if (room.clients.has(clientId) && room.started) {
          if (room.wagers.size > 0 || room.swaps.size > 0) {
            startNewRound(room);
          }
          break;
        }
      }
    }

    else if (msg.type === "leave_room") {
      removeClientFromRoom(clientId);
    }

    else if (msg.type === "game_action") {
      for (const room of rooms.values()) {
        if (!room.clients.has(clientId)) continue;
        const act = msg.action;
        const pay = msg.payload || {};

        if (act === "taunt") {
          for (const [oid, ows] of room.clients.entries()) {
            if (oid !== clientId) send(ows, { type: "game_action", action: "taunt", sender_id: clientId, payload: pay });
          }
        } else if (act === "wager") {
          room.wagers.set(clientId, Number(pay.amount) || 0);
          console.log(`[Room ${room.code}] Wager from #${clientId}: $${pay.amount} (${room.wagers.size}/${room.clients.size})`);
          broadcastRoom(room, { type: "game_action", action: "wager_update", sender_id: clientId, payload: { count: room.wagers.size, total: room.clients.size } });
          if (room.wagers.size >= room.clients.size) {
            const allWagers = {};
            for (const [cid, amt] of room.wagers.entries()) allWagers[cid] = amt;
            console.log(`[Room ${room.code}] All wagers locked! Dealing...`);
            broadcastRoom(room, { type: "game_action", action: "all_wagers_locked", sender_id: 0, payload: { wagers: allWagers } });
          }
        } else if (act === "swaps") {
          const indices = Array.isArray(pay.indices) ? pay.indices : [];
          room.swaps.set(clientId, indices);
          console.log(`[Room ${room.code}] Swaps from #${clientId}: [${indices}] (${room.swaps.size}/${room.clients.size})`);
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
          if (room.swaps.size >= room.clients.size) {
            const allHands = {};
            const allSwaps = {};
            for (const [cid, h] of room.hands.entries()) allHands[cid] = h;
            for (const [cid, s] of room.swaps.entries()) allSwaps[cid] = s;
            console.log(`[Room ${room.code}] All swaps resolved! Showdown...`);
            broadcastRoom(room, { type: "game_action", action: "all_swaps_resolved", sender_id: 0, payload: { hands: allHands, swaps: allSwaps } });
          }
        }
        break;
      }
    }
  });

  ws.on("close", () => {
    console.log(`Client #${clientId} disconnected`);
    removeClientFromRoom(clientId);
  });
});

console.log(`PAIR'D Authoritative Multiplayer Server running on port ${PORT}`);
