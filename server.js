const WebSocket = require('ws');
const http = require('http');

const server = http.createServer((req, res) => {
    if (req.url === '/health') {
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ status: 'ok', agentsCount: agents.size }));
        return;
    }
    res.writeHead(200, { 'Content-Type': 'text/plain' });
    res.end('RMSCI Multi-Host Relay Server is Running\n');
});

const wss = new WebSocket.Server({ server });

// Map<nodeId, { ws, nodeId, hostname, os, connectedAt }>
const agents = new Map();
const viewers = new Set();

function getAgentList() {
    return Array.from(agents.values()).map((a) => ({
        node_id: a.nodeId,
        hostname: a.hostname,
        os: a.os,
        connected_at: a.connectedAt,
    }));
}

function broadcastAgents() {
    const payload = JSON.stringify({
        type: 'agent_list',
        agents: getAgentList(),
    });
    for (const viewer of viewers) {
        if (viewer.readyState === WebSocket.OPEN) {
            viewer.send(payload);
        }
    }
}

function findAgentBySocket(ws) {
    for (const [id, info] of agents.entries()) {
        if (info.ws === ws) return id;
    }
    return null;
}

wss.on('connection', (ws) => {
    ws.isAlive = true;
    ws.on('pong', () => {
        ws.isAlive = true;
    });

    ws.on('message', (message, isBinary) => {
        if (!isBinary) {
            const msgStr = message.toString().trim();

            // Plain string registration fallback
            if (msgStr === 'register_agent') {
                const fallbackId = `node_${Date.now().toString(36)}`;
                agents.set(fallbackId, {
                    ws,
                    nodeId: fallbackId,
                    hostname: fallbackId,
                    os: 'unknown',
                    connectedAt: new Date().toISOString(),
                });
                ws.send(JSON.stringify({ type: 'registered', role: 'agent', node_id: fallbackId }));
                broadcastAgents();
                return;
            }

            if (msgStr === 'register_viewer') {
                viewers.add(ws);
                ws.send(JSON.stringify({ type: 'agent_list', agents: getAgentList() }));
                return;
            }

            // JSON control / registration messages
            try {
                const data = JSON.parse(msgStr);

                if (data.type === 'register_agent') {
                    const nodeId = data.node_id || `node_${Date.now().toString(36)}`;
                    agents.set(nodeId, {
                        ws,
                        nodeId,
                        hostname: data.hostname || nodeId,
                        os: data.os || 'unknown',
                        connectedAt: new Date().toISOString(),
                    });
                    ws.send(JSON.stringify({ type: 'registered', role: 'agent', node_id: nodeId }));
                    broadcastAgents();
                    return;
                }

                if (data.type === 'register_viewer' || data.role === 'controller') {
                    viewers.add(ws);
                    ws.send(JSON.stringify({ type: 'agent_list', agents: getAgentList() }));
                    return;
                }

                // Viewer -> specific Agent
                const senderAgentId = findAgentBySocket(ws);
                if (!senderAgentId && viewers.has(ws)) {
                    const targetId = data.target_id || data.node_id;
                    if (!targetId) return;
                    const targetAgent = agents.get(targetId);
                    if (targetAgent && targetAgent.ws.readyState === WebSocket.OPEN) {
                        targetAgent.ws.send(JSON.stringify({ ...data, target_id: targetId }));
                    }
                    return;
                }

                // Agent -> Viewers (attach node_id so UI knows which host replied)
                if (senderAgentId) {
                    const enriched = JSON.stringify({
                        ...data,
                        node_id: data.node_id || senderAgentId,
                    });
                    for (const viewer of viewers) {
                        if (viewer.readyState === WebSocket.OPEN) {
                            viewer.send(enriched);
                        }
                    }
                }
                return;
            } catch (_) {
                // Non-JSON text fallthrough
            }
        }

        // Binary frames (e.g., JPEG screen stream) from an agent -> all viewers
        const senderAgentId = findAgentBySocket(ws);
        if (senderAgentId && isBinary) {
            // Prefix 4-byte length + UTF-8 nodeId header frame or send metadata + binary
            const meta = JSON.stringify({ type: 'frame_meta', node_id: senderAgentId });
            for (const viewer of viewers) {
                if (viewer.readyState === WebSocket.OPEN) {
                    viewer.send(meta);
                    viewer.send(message, { binary: true });
                }
            }
        }
    });

    ws.on('close', () => {
        const closedAgentId = findAgentBySocket(ws);
        if (closedAgentId) {
            agents.delete(closedAgentId);
            broadcastAgents();
        }
        viewers.delete(ws);
    });
});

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
    console.log(`RMSCI Multi-Host Relay listening internally on port ${PORT}`);
});
