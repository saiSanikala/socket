// server.js
// Simple WebSocket server that groups clients by "id" query parameter.
// Messages from any client on an id are forwarded to all *other* clients on the same id.

const http = require('http');
const WebSocket = require('ws');
const url = require('url');

const PORT = process.env.PORT || 8080;

// Map of id -> Set of WebSocket connections
const groups = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200);
  res.end('WebSocket server running\n');
});

const wss = new WebSocket.Server({ noServer: true, maxPayload: 64 * 1024 }); // max 64KB per message

server.on('upgrade', (request, socket, head) => {
  // parse id from query parameter: ws://host:port/?id=someId
  const { query } = url.parse(request.url || '', true);
  const id = query && query.id;

  if (!id) {
    socket.write('HTTP/1.1 400 Bad Request\r\n\r\nMissing id');
    socket.destroy();
    return;
  }

  // Accept the connection
  wss.handleUpgrade(request, socket, head, (ws) => {
    ws.clientId = id;
    wss.emit('connection', ws, request);
  });
});

wss.on('connection', (ws, request) => {
  const id = ws.clientId;
  console.log(`[+] connection for id=${id}`);

  // Add to group
  if (!groups.has(id)) groups.set(id, new Set());
  const set = groups.get(id);
  set.add(ws);

  // Optional: send ack
  ws.send(JSON.stringify({ type: 'connected', id, peers: set.size }));

  ws.isAlive = true;
  ws.on('pong', () => (ws.isAlive = true));

  ws.on('message', (data) => {
    // we forward the message to other clients in same group
    // accept string or Buffer. For machine messages, consider JSON.
    // We'll forward as-is, but you can choose to wrap/validate.
    try {
      // If messages are JSON, you may want to validate here.
      // For now forward to others.
      const peers = groups.get(id);
      if (!peers) return;

      for (const peer of peers) {
        if (peer !== ws && peer.readyState === WebSocket.OPEN) {
          peer.send(data);
        }
      }
    } catch (err) {
      console.error('Error forwarding message:', err);
    }
  });

  ws.on('close', (code, reason) => {
    console.log(`[-] disconnected id=${id} (${code})`);
    const peers = groups.get(id);
    if (peers) {
      peers.delete(ws);
      if (peers.size === 0) groups.delete(id);
    }
  });

  ws.on('error', (err) => {
    console.error('ws error:', err);
  });
});

// heartbeat to remove dead connections
const interval = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      ws.terminate();
      return;
    }
    ws.isAlive = false;
    ws.ping(() => {});
  });
}, 30_000);

wss.on('close', () => clearInterval(interval));

server.listen(PORT, () => {
  console.log(`WebSocket server listening on ws://0.0.0.0:${PORT}/?id=YOUR_ID`);
});
