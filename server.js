const WebSocket = require('ws');
const http = require('http');

const server = http.createServer((req, res) => {
    if (req.url === '/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ status: 'ok', agentConnected: Boolean(agentConnection) }));
        return;
    }
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('RMSCI Relay Server is Running\n');
});

const wss = new WebSocket.Server({ server });

let agentConnection = null;
const viewers = new Set();

wss.on('connection', (ws) => {
    ws.isAlive = true;
    ws.on('pong', () => {
        ws.isAlive = true;
    });

    console.log('New connection established.');

    ws.on('message', (message, isBinary) => {
        if (!isBinary) {
            const msgStr = message.toString().trim();

            if (msgStr === 'register_agent') {
                agentConnection = ws;
                console.log('>>> RMSCI Agent Registered');
                return;
            }
            if (msgStr === 'register_viewer') {
                viewers.add(ws);
                console.log('>>> RMSCI Viewer Connected');
                return;
            }
        }

        // Forward binary frames or text messages from agent -> all viewers
        if (ws === agentConnection) {
            for (const viewer of viewers) {
                if (viewer.readyState === WebSocket.OPEN) {
                    viewer.send(message, { binary: isBinary });
                }
            }
        }
        // Forward control/file messages from viewer -> agent
        else if (viewers.has(ws)) {
            if (agentConnection && agentConnection.readyState === WebSocket.OPEN) {
                agentConnection.send(message, { binary: isBinary });
            }
        }
    });

    ws.on('close', () => {
        if (ws === agentConnection) {
            console.log('>>> RMSCI Agent Disconnected');
            agentConnection = null;
        }
        viewers.delete(ws);
        console.log('Connection closed.');
    });
});

// Detect dead sockets behind proxy idle timeouts
const heartbeatInterval = setInterval(() => {
    wss.clients.forEach((ws) => {
        if (ws.isAlive === false) {
            return ws.terminate();
        }
        ws.isAlive = false;
        ws.ping();
    });
}, 25000);

wss.on('close', () => {
    clearInterval(heartbeatInterval);
});

const PORT = process.env.PORT || 10000;
server.listen(PORT, '0.0.0.0', () => {
    console.log(`RMSCI2 Relay server listening internally on port ${PORT}`);
});
