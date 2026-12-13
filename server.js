const express = require("express");
const http = require("http");
const { Server } = require("socket.io");

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: true } });
const PORT = process.env.PORT || 3000;

app.use(express.static("public"));

const waiting = [];
const partners = new Map();
const locations = new Map();

function cleanQueue() {
  for (let i = waiting.length - 1; i >= 0; i--) {
    if (!waiting[i].connected || waiting[i].data.matched) waiting.splice(i, 1);
  }
}
function onlineCount() { return io.engine.clientsCount; }

io.on("connection", (socket) => {
  // 城市由前端通过 IP 定位服务估算后提交；服务端不向其他用户暴露 IP。
  socket.on("set-location", (city) => {
    const safe = typeof city === "string" ? city.slice(0, 40) : "中国";
    locations.set(socket.id, safe || "中国");
    socket.emit("location-ready", safe || "中国");
  });

  socket.on("join-queue", () => {
    if (partners.has(socket.id)) return;
    cleanQueue();
    socket.emit("queue-status", { waiting: true });
    const other = waiting.find(s => s.id !== socket.id && s.connected && !partners.has(s.id));
    if (other) {
      const idx = waiting.findIndex(s => s.id === other.id);
      if (idx >= 0) waiting.splice(idx, 1);
      partners.set(socket.id, other.id);
      partners.set(other.id, socket.id);
      const room = [socket.id, other.id].sort().join(":");
      socket.join(room); other.join(room);
      const cityA = locations.get(socket.id) || "中国";
      const cityB = locations.get(other.id) || "中国";
      socket.emit("matched", { room, city: cityB });
      other.emit("matched", { room, city: cityA });
    } else {
      waiting.push(socket);
    }
  });

  socket.on("chat-message", (text) => {
    const partnerId = partners.get(socket.id);
    if (!partnerId || typeof text !== "string") return;
    const message = text.trim().slice(0, 1000);
    if (!message) return;
    const room = [socket.id, partnerId].sort().join(":");
    io.to(room).emit("chat-message", { text: message, sender: socket.id, time: Date.now() });
  });

  socket.on("leave-chat", () => {
    const partnerId = partners.get(socket.id);
    partners.delete(socket.id);
    if (partnerId) {
      partners.delete(partnerId);
      io.to(partnerId).emit("partner-left");
    }
    socket.emit("chat-ended");
  });

  socket.on("disconnect", () => {
    const i = waiting.findIndex(s => s.id === socket.id);
    if (i >= 0) waiting.splice(i, 1);
    const partnerId = partners.get(socket.id);
    partners.delete(socket.id);
    if (partnerId) {
      partners.delete(partnerId);
      io.to(partnerId).emit("partner-left");
    }
    locations.delete(socket.id);
  });
});

io.on("connection", () => io.emit("online-count", onlineCount()));
setInterval(() => io.emit("online-count", onlineCount()), 5000);

server.listen(PORT, () => console.log(`网站已启动：http://localhost:${PORT}`));
