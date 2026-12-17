const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static("public"));
app.get("/health", (req, res) => res.send("ok"));

const MAX = 5;
const rooms = new Map();

function roomList() {
  return [...rooms.entries()].map(([name, m]) => ({ name, count: m.size }));
}
function broadcastRooms() {
  io.emit("rooms", roomList());
}

io.on("connection", (socket) => {
  socket.emit("rooms", roomList());

  socket.on("join", (info) => {
    if (socket.data.room) return;
    const room = String((info && info.room) || "").trim().slice(0, 30);
    const name = String((info && info.name) || "").trim().slice(0, 20) || "Guest";
    if (!room) return;
    const members = rooms.get(room) || new Map();
    if (members.size >= MAX) {
      socket.emit("full");
      return;
    }
    const peers = [...members.entries()].map(([id, n]) => ({ id, name: n }));
    members.set(socket.id, name);
    rooms.set(room, members);
    socket.join(room);
    socket.data.room = room;
    socket.emit("peers", peers);
    socket.to(room).emit("joined", { id: socket.id, name });
    broadcastRooms();
  });

  socket.on("signal", ({ to, data }) => {
    io.to(to).emit("signal", { from: socket.id, data });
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

  socket.on("disconnect", () => {
    const room = socket.data.room;
    if (!room) return;
    const members = rooms.get(room);
    if (members) {
      members.delete(socket.id);
      if (members.size === 0) rooms.delete(room);
    }
    socket.to(room).emit("left", socket.id);
    broadcastRooms();
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("Listening on " + PORT));
