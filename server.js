const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static("public"));
app.get("/health", (req, res) => res.send("ok"));

const MAX = 5;
const MAX_PENDING = 10;
const rooms = new Map();

function clean(v, n) {
  return String(v || "").trim().slice(0, n);
}

function roomList() {
  const out = [];
  rooms.forEach((r, name) => {
    if (!r.password) out.push({ name: name, count: r.members.size, approval: r.approval });
  });
  return out;
}

function broadcastRooms() {
  io.emit("rooms", roomList());
}

function sock(id) {
  return io.sockets.sockets.get(id);
}

function addMember(socket, roomName, room, name) {
  const peers = [];
  room.members.forEach((n, id) => peers.push({ id: id, name: n }));
  room.members.set(socket.id, name);
  socket.join(roomName);
  socket.data.room = roomName;
  socket.data.pendingRoom = null;
  socket.emit("peers", {
    peers: peers,
    hostId: room.hostId,
    isPrivate: !!room.password,
    approval: room.approval
  });
  socket.to(roomName).emit("joined", { id: socket.id, name: name });
  broadcastRooms();
}

function cancelPending(socket) {
  const name = socket.data.pendingRoom;
  if (!name) return;
  socket.data.pendingRoom = null;
  const room = rooms.get(name);
  if (room && room.pending.delete(socket.id)) {
    io.to(room.hostId).emit("requestGone", socket.id);
  }
}

function denyAll(room, evt) {
  room.pending.forEach((n, id) => {
    const s = sock(id);
    if (s) {
      s.data.pendingRoom = null;
      s.emit(evt);
    }
  });
  room.pending.clear();
}

function removeFromRoom(socket) {
  const name = socket.data.room;
  if (!name) return;
  const room = rooms.get(name);
  socket.leave(name);
  socket.data.room = null;
  if (!room) return;
  room.members.delete(socket.id);
  if (room.members.size === 0) {
    denyAll(room, "denied");
    rooms.delete(name);
  } else {
    io.to(name).emit("left", socket.id);
    if (room.hostId === socket.id) {
      room.hostId = room.members.keys().next().value;
      io.to(name).emit("host", room.hostId);
      room.pending.forEach((n, id) => {
        io.to(room.hostId).emit("joinRequest", { id: id, name: n });
      });
    }
  }
  broadcastRooms();
}

function hostOf(socket) {
  const name = socket.data.room;
  const room = name ? rooms.get(name) : null;
  if (room && room.hostId === socket.id) return { name: name, room: room };
  return null;
}

io.on("connection", (socket) => {
  socket.emit("rooms", roomList());

  socket.on("join", (info) => {
    if (socket.data.room || socket.data.pendingRoom) return;
    const name = clean(info && info.name, 20) || "Guest";
    const roomName = clean(info && info.room, 30);
    const pass = clean(info && info.password, 30);
    if (!roomName) return;

    let room = rooms.get(roomName);
    if (!room) {
      room = {
        members: new Map(),
        hostId: socket.id,
        password: pass,
        approval: !!(info && info.approval),
        pending: new Map()
      };
      rooms.set(roomName, room);
      addMember(socket, roomName, room, name);
      return;
    }
    if (room.password && room.password !== pass) {
      socket.emit("badpass");
      return;
    }
    if (room.members.size >= MAX) {
      socket.emit("full");
      return;
    }
    const hasKey = !!room.password && room.password === pass;
    if (room.approval && !hasKey) {
      if (room.pending.size >= MAX_PENDING) {
        socket.emit("busy");
        return;
      }
      room.pending.set(socket.id, name);
      socket.data.pendingRoom = roomName;
      socket.emit("waiting");
      io.to(room.hostId).emit("joinRequest", { id: socket.id, name: name });
      return;
    }
    addMember(socket, roomName, room, name);
  });

  socket.on("cancelJoin", () => cancelPending(socket));

  socket.on("approve", (id) => {
    const h = hostOf(socket);
    if (!h) return;
    const name = h.room.pending.get(id);
    h.room.pending.delete(id);
    const target = sock(id);
    if (!target || name === undefined) return;
    if (h.room.members.size >= MAX) {
      target.data.pendingRoom = null;
      target.emit("full");
      return;
    }
    addMember(target, h.name, h.room, name);
  });

  socket.on("deny", (id) => {
    const h = hostOf(socket);
    if (!h || !h.room.pending.has(id)) return;
    h.room.pending.delete(id);
    const target = sock(id);
    if (target) {
      target.data.pendingRoom = null;
      target.emit("denied");
    }
  });

  socket.on("signal", (m) => {
    const target = sock(m && m.to);
    if (!target || !socket.data.room || target.data.room !== socket.data.room) return;
    target.emit("signal", { from: socket.id, data: m.data });
  });

  socket.on("speaking", (v) => {
    if (socket.data.room) {
      socket.to(socket.data.room).emit("speaking", { id: socket.id, v: !!v });
    }
  });

  socket.on("muted", (v) => {
    if (socket.data.room) {
      socket.to(socket.data.room).emit("muted", { id: socket.id, v: !!v });
    }
  });

  socket.on("chat", (text) => {
    const roomName = socket.data.room;
    const room = roomName ? rooms.get(roomName) : null;
    const t = clean(text, 300);
    if (!room || !t) return;
    const now = Date.now();
    if (now - (socket.data.lastChat || 0) < 300) return;
    socket.data.lastChat = now;
    io.to(roomName).emit("chat", {
      id: socket.id,
      name: room.members.get(socket.id),
      text: t
    });
  });

  socket.on("kick", (id) => {
    const h = hostOf(socket);
    if (!h || id === socket.id || !h.room.members.has(id)) return;
    const target = sock(id);
    if (target) {
      target.emit("kicked");
      removeFromRoom(target);
    }
  });

  socket.on("forceMute", (id) => {
    const h = hostOf(socket);
    if (!h || id === socket.id || !h.room.members.has(id)) return;
    io.to(id).emit("forceMute");
  });

  socket.on("endAll", () => {
    const h = hostOf(socket);
    if (!h) return;
    io.to(h.name).emit("ended");
    denyAll(h.room, "denied");
    h.room.members.forEach((n, id) => {
      const s = sock(id);
      if (s) {
        s.leave(h.name);
        s.data.room = null;
      }
    });
    rooms.delete(h.name);
    broadcastRooms();
  });

  socket.on("disconnect", () => {
    cancelPending(socket);
    removeFromRoom(socket);
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("Listening on " + PORT));
