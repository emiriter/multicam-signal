const WebSocket = require("ws");
const http = require("http");
const crypto = require("crypto");

const server = http.createServer((req, res) => {
  res.writeHead(200);
  res.end("Servidor de señalización MultiCam OK");
});

const wss = new WebSocket.Server({ server });

// Leer el token secreto desde las variables de entorno (Render)
const SECRET_TOKEN = process.env.AUTH_TOKEN;
if (!SECRET_TOKEN) {
  console.error("❌ ERROR FATAL: La variable de entorno AUTH_TOKEN no está definida.");
  process.exit(1);
}

// Función para validar el token en la URL de conexión
function isValidToken(requestUrl) {
  try {
    // Construir una URL completa a partir de la ruta relativa
    const url = new URL(requestUrl, `http://${server.address().address}`);
    const token = url.searchParams.get("token");
    if (!token) return false;
    // Comparación segura para evitar ataques de timing
    return crypto.timingSafeEqual(Buffer.from(token), Buffer.from(SECRET_TOKEN));
  } catch (e) {
    return false;
  }
}

// Estructura para almacenar salas: { roomId: { control: WebSocket, slaves: { slaveId: WebSocket } } }
const rooms = {};

function log(mensaje) {
  console.log(`[${new Date().toISOString()}] ${mensaje}`);
}

wss.on("connection", (ws, req) => {
  // 🔐 Verificar token antes de cualquier otra cosa
  if (!isValidToken(req.url)) {
    log(`⛔ CONEXIÓN BLOQUEADA: Token inválido o faltante.`);
    ws.close(1008, "Token de autenticación inválido");
    return;
  }

  ws.id = Math.random().toString(36).substr(2, 9);
  log(`🔓 Conexión autorizada: ${ws.id}`);

  ws.on("message", (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }
    const { type, roomId, slaveId, data } = msg;

    switch (type) {
      // --- ESCLAVO se une a una sala ---
      case "slave-join":
        if (!rooms[roomId]) rooms[roomId] = { control: null, slaves: {} };
        rooms[roomId].slaves[slaveId] = ws;
        ws.roomId = roomId;
        ws.slaveId = slaveId;
        ws.role = "slave";
        log(`Esclavo [${slaveId}] se unió a sala [${roomId}]`);
        // Avisar al control si ya está conectado
        const ctrl = rooms[roomId].control;
        if (ctrl && ctrl.readyState === WebSocket.OPEN) {
          ctrl.send(JSON.stringify({ type: "slave-joined", slaveId }));
        }
        break;

      // --- CONTROL se une a una sala ---
      case "control-join":
        if (!rooms[roomId]) rooms[roomId] = { control: null, slaves: {} };
        rooms[roomId].control = ws;
        ws.roomId = roomId;
        ws.role = "control";
        log(`Control se unió a sala [${roomId}]`);
        const existingSlaves = Object.keys(rooms[roomId].slaves);
        ws.send(JSON.stringify({ type: "control-joined", existingSlaves }));
        break;

      // --- Señalización WebRTC (offer, answer, ice_candidate) ---
      case "offer":
      case "answer":
      case "ice_candidate": {
        const room = rooms[roomId];
        if (!room) return;
        if (ws.role === "control") {
          const slave = room.slaves[slaveId];
          if (slave && slave.readyState === WebSocket.OPEN) {
            slave.send(JSON.stringify({ type, data, fromControl: true }));
          }
        } else if (ws.role === "slave") {
          const control = room.control;
          if (control && control.readyState === WebSocket.OPEN) {
            control.send(JSON.stringify({ type, data, slaveId: ws.slaveId }));
          }
        }
        break;
      }

      // --- Comando del control hacia esclavo(s) ---
      case "command": {
        const roomCmd = rooms[roomId];
        if (!roomCmd || ws.role !== "control") return;
        if (slaveId) {
          const target = roomCmd.slaves[slaveId];
          if (target && target.readyState === WebSocket.OPEN) {
            target.send(JSON.stringify({ type: "command", data }));
          }
        } else {
          // Broadcast a todos los esclavos de la sala
          Object.values(roomCmd.slaves).forEach(slave => {
            if (slave.readyState === WebSocket.OPEN) {
              slave.send(JSON.stringify({ type: "command", data }));
            }
          });
        }
        break;
      }
    }
  });

  ws.on("close", () => {
    const { roomId, slaveId, role } = ws;
    if (!roomId || !rooms[roomId]) return;
    if (role === "slave") {
      delete rooms[roomId].slaves[slaveId];
      log(`Esclavo [${slaveId}] salió de sala [${roomId}]`);
      const control = rooms[roomId].control;
      if (control && control.readyState === WebSocket.OPEN) {
        control.send(JSON.stringify({ type: "slave-left", slaveId }));
      }
    } else if (role === "control") {
      rooms[roomId].control = null;
      log(`Control salió de sala [${roomId}]`);
    }
    // Limpiar sala si quedó vacía
    if (!rooms[roomId].control && Object.keys(rooms[roomId].slaves).length === 0) {
      delete rooms[roomId];
      log(`Sala [${roomId}] eliminada`);
    }
  });
});

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => {
  log(`Servidor MultiCam ejecutándose en puerto ${PORT}`);
});
