const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server);

app.use(express.static("public"));
app.get("/health", (req, res) => res.send("ok"));

const MAX = 5;

io.on("connection", (socket) => {
  socket.on("join", (room) => {
    const members = io.sockets.adapter.rooms.get(room);
    const count = members ? members.size : 0;
    if (count >= MAX) {
      socket.emit("full");
      return;
    }
    const others = members ? [...members] : [];
    socket.join(room);
    socket.data.room = room;
    socket.emit("peers", others);
  });

  socket.on("signal", ({ to, data }) => {
    io.to(to).emit("signal", { from: socket.id, data });
  });

  socket.on("disconnect", () => {
    if (socket.data.room) {
      socket.to(socket.data.room).emit("left", socket.id);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log("Listening on " + PORT));
