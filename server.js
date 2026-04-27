const WebSocket = require("ws");
const http = require("http");

const server = http.createServer((req, res) => {
  res.writeHead(200);
  res.end("Servidor de señalización MultiCam OK");
});

const wss = new WebSocket.Server({ server });

const salas = {};

function log(mensaje) {
  console.log(`[${new Date().toISOString()}] ${mensaje}`);
}

wss.on("connection", (ws) => {
  ws.id = Math.random().toString(36).substr(2, 9);
  log(`Nueva conexión: ${ws.id}`);

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    const { type, roomId, slaveId, data } = msg;

    switch (type) {
      case "slave-join":
        if (!salas[roomId]) salas[roomId] = { control: null, esclavos: {} };
        salas[roomId].esclavos[slaveId] = ws;
        ws.roomId = roomId;
        ws.slaveId = slaveId;
        ws.role = "slave";
        log(`Esclavo [${slaveId}] se unió a sala [${roomId}]`);
        const ctrl = salas[roomId].control;
        if (ctrl && ctrl.readyState === WebSocket.OPEN) {
          ctrl.send(JSON.stringify({ type: "slave-joined", slaveId }));
        }
        break;

      case "control-join":
        if (!salas[roomId]) salas[roomId] = { control: null, esclavos: {} };
        salas[roomId].control = ws;
        ws.roomId = roomId;
        ws.role = "control";
        log(`Control se unió a sala [${roomId}]`);
        const esclavosExistentes = Object.keys(salas[roomId].esclavos);
        ws.send(JSON.stringify({ type: "control-joined", existingSlaves: esclavosExistentes }));
        break;

      case "offer":
      case "answer":
      case "ice_candidate":
        const sala = salas[roomId];
        if (!sala) return;
        if (ws.role === "control") {
          const esclavo = sala.esclavos[slaveId];
          if (esclavo && esclavo.readyState === WebSocket.OPEN)
            esclavo.send(JSON.stringify({ type, data, fromControl: true }));
        } else if (ws.role === "slave") {
          const control = sala.control;
          if (control && control.readyState === WebSocket.OPEN)
            control.send(JSON.stringify({ type, data, slaveId: ws.slaveId }));
        }
        break;

      case "command":
        const salaCmd = salas[roomId];
        if (!salaCmd || ws.role !== "control") return;
        if (slaveId) {
          const esclavo = salaCmd.esclavos[slaveId];
          if (esclavo && esclavo.readyState === WebSocket.OPEN)
            esclavo.send(JSON.stringify({ type: "command", data }));
        } else {
          Object.values(salaCmd.esclavos).forEach(esclavo => {
            if (esclavo.readyState === WebSocket.OPEN)
              esclavo.send(JSON.stringify({ type: "command", data }));
          });
        }
        break;
    }
  });

  ws.on("close", () => {
    const { roomId, slaveId, role } = ws;
    if (!roomId || !salas[roomId]) return;
    if (role === "slave") {
      delete salas[roomId].esclavos[slaveId];
      log(`Esclavo [${slaveId}] salió`);
      const control = salas[roomId].control;
      if (control && control.readyState === WebSocket.OPEN)
        control.send(JSON.stringify({ type: "slave-left", slaveId }));
    } else if (role === "control") {
      salas[roomId].control = null;
      log(`Control salió`);
    }
    if (!salas[roomId].control && Object.keys(salas[roomId].esclavos).length === 0)
      delete salas[roomId];
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => log(`Servidor MultiCam ejecutándose en puerto ${PORT}`));