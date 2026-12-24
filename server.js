
const http = require("http");
const crypto = require("crypto");
const { WebSocketServer, WebSocket } = require("ws");

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("SX.Meraj Remote Server is running!");
});

const wss = new WebSocketServer({
  server,
  maxPayload: 16 * 1024
});

const rooms = new Map();

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function newCode() {
  let code;
  do {
    code = String(crypto.randomInt(100000, 1000000));
  } while (rooms.has(code));
  return code;
}

function removeClient(ws) {
  const room = rooms.get(ws.room);
  if (!room) return;

  if (room.controller === ws) {
    send(room.receiver, { type: "disconnected" });
    rooms.delete(ws.room);
  } else if (room.receiver === ws) {
    send(room.controller, { type: "disconnected" });
    room.receiver = null;
    room.approved = false;
  }
}

wss.on("connection", ws => {
  ws.on("message", raw => {
    let msg;

    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return send(ws, { type: "error", message: "Invalid data" });
    }

    if (!msg || typeof msg.type !== "string") return;

    if (msg.type === "create-room") {
      if (ws.room) return;

      const code = newCode();
      rooms.set(code, {
        controller: ws,
        receiver: null,
        approved: false
      });

      ws.room = code;
      ws.role = "controller";

      return send(ws, {
        type: "room-created",
        code
      });
    }

    if (msg.type === "join-room") {
      const code = String(msg.code || "");
      const room = rooms.get(code);

      if (!/^\d{6}$/.test(code) || !room || room.receiver) {
        return send(ws, {
          type: "error",
          message: "Room unavailable"
        });
      }

      room.receiver = ws;
      ws.room = code;
      ws.role = "receiver";

      send(ws, { type: "approval-required" });
      send(room.controller, { type: "receiver-waiting" });
      return;
    }

    const room = rooms.get(ws.room);
    if (!room) return;

    if (
      msg.type === "approve" &&
      ws === room.receiver
    ) {
      room.approved = true;
      send(room.controller, { type: "approved" });
      send(room.receiver, { type: "approved" });
      return;
    }

    if (msg.type === "reject" && ws === room.receiver) {
      send(room.controller, { type: "rejected" });
      send(ws, { type: "rejected" });
      rooms.delete(ws.room);
      return;
    }

    const allowed = [
      "offer",
      "answer",
      "ice-candidate"
    ];

    if (
      allowed.includes(msg.type) &&
      room.approved
    ) {
      const peer =
        ws === room.controller
          ? room.receiver
          : room.controller;

      if (peer) {
        send(peer, {
          type: msg.type,
          data: msg.data
        });
      }
    }

    if (msg.type === "disconnect") {
      removeClient(ws);
      ws.room = null;
      send(ws, { type: "disconnected" });
    }
  });

  ws.on("close", () => removeClient(ws));
  ws.on("error", () => removeClient(ws));
});

const PORT = process.env.PORT || 10000;

server.listen(PORT, "0.0.0.0", () => {
  console.log("SX.Meraj server running on " + PORT);
});
