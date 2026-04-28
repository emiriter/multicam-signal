const WebSocket = require("ws");
const http = require("http");

const server = http.createServer((req, res) => {
  res.writeHead(200);
  res.end("Servidor de señalización MultiCam OK");
});

const wss = new WebSocket.Server({ server });

const rooms = {};

function log(msg) {
  console.log(`[${new Date().toISOString()}] ${msg}`);
}

wss.on("connection", (ws, req) => {
  log(`Nueva conexión aceptada (sin verificación de token)`);
  ws.id = Math.random().toString(36).substr(2, 9);
  log(`ID: ${ws.id}`);

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    const { type, roomId, slaveId, data } = msg;

    switch (type) {
      case "slave-join":
        if (!rooms[roomId]) rooms[roomId] = { control: null, slaves: {} };
        rooms[roomId].slaves[slaveId] = ws;
        ws.roomId = roomId;
        ws.slaveId = slaveId;
        ws.role = "slave";
        log(`Esclavo [${slaveId}] unido a sala [${roomId}]`);
        const ctrl = rooms[roomId].control;
        if (ctrl && ctrl.readyState === WebSocket.OPEN) {
          ctrl.send(JSON.stringify({ type: "slave-joined", slaveId }));
        }
        break;

      case "control-join":
        if (!rooms[roomId]) rooms[roomId] = { control: null, slaves: {} };
        rooms[roomId].control = ws;
        ws.roomId = roomId;
        ws.role = "control";
        log(`Control unido a sala [${roomId}]`);
        const existing = Object.keys(rooms[roomId].slaves);
        ws.send(JSON.stringify({ type: "control-joined", existingSlaves: existing }));
        break;

      case "offer":
      case "answer":
      case "ice_candidate":
        const room = rooms[roomId];
        if (!room) return;
        if (ws.role === "control") {
          const slave = room.slaves[slaveId];
          if (slave && slave.readyState === WebSocket.OPEN)
            slave.send(JSON.stringify({ type, data, fromControl: true }));
        } else if (ws.role === "slave") {
          const control = room.control;
          if (control && control.readyState === WebSocket.OPEN)
            control.send(JSON.stringify({ type, data, slaveId: ws.slaveId }));
        }
        break;

      case "command":
        const roomCmd = rooms[roomId];
        if (!roomCmd || ws.role !== "control") return;
        if (slaveId) {
          const target = roomCmd.slaves[slaveId];
          if (target && target.readyState === WebSocket.OPEN)
            target.send(JSON.stringify({ type: "command", data }));
        } else {
          Object.values(roomCmd.slaves).forEach(s => {
            if (s.readyState === WebSocket.OPEN)
              s.send(JSON.stringify({ type: "command", data }));
          });
        }
        break;
    }
  });

  ws.on("close", () => {
    const { roomId, slaveId, role } = ws;
    if (!roomId || !rooms[roomId]) return;
    if (role === "slave") {
      delete rooms[roomId].slaves[slaveId];
      log(`Esclavo [${slaveId}] salió`);
      const control = rooms[roomId].control;
      if (control && control.readyState === WebSocket.OPEN)
        control.send(JSON.stringify({ type: "slave-left", slaveId }));
    } else if (role === "control") {
      rooms[roomId].control = null;
      log(`Control salió`);
    }
    if (!rooms[roomId].control && Object.keys(rooms[roomId].slaves).length === 0) {
      delete rooms[roomId];
      log(`Sala [${roomId}] eliminada`);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => log(`Servidor MultiCam sin validación ejecutándose en puerto ${PORT}`));
