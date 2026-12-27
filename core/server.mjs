import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { ChaosNetworkBus } from './chaosBus.mjs';
import { RaftNode } from './raftNode.mjs';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(__dirname, '..');

export function createCluster(nodeIds = ['arnab-1', 'arnab-2', 'arnab-3', 'arnab-4', 'arnab-5']) {
  const bus = new ChaosNetworkBus({ dropRate: 0.02, minLagMs: 5, maxLagMs: 25 });
  const nodes = nodeIds.map((id) => {
    const n = new RaftNode({ id, peers: nodeIds, bus, electionBaseMs: 220 });
    bus.register(n);
    return n;
  });
  for (const n of nodes) n.start();
  return {
    bus,
    nodes,
    snapshot() {
      return {
        ts: Date.now(),
        network: {
          minLagMs: bus.minLagMs,
          maxLagMs: bus.maxLagMs,
          dropRate: bus.dropRate,
          stats: bus.stats,
          packets: bus.recentPackets.slice(-10),
        },
        nodes: nodes.map((n) => n.status()),
      };
    },
    shutdown() {
      for (const n of nodes) n.stop();
    },
  };
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  const cluster = createCluster();
  const port = Number(process.env.PORT || 4545);

  const server = http.createServer((req, res) => {
    const url = new URL(req.url, 'http://localhost');

    if (req.method === 'GET' && url.pathname === '/api/state') {
      res.writeHead(200, { 'Content-Type': 'application/json' });
      return res.end(JSON.stringify(cluster.snapshot()));
    }

    if (req.method === 'POST' && url.pathname === '/api/propose') {
      let body = '';
      req.on('data', (c) => (body += c));
      req.on('end', () => {
        const data = JSON.parse(body || '{}');
        const leader = cluster.nodes.find((n) => n.alive && n.role === 'LEADER');
        if (!leader) {
          res.writeHead(503, { 'Content-Type': 'application/json' });
          return res.end(JSON.stringify({ ok: false, error: 'Election in progress — no leader' }));
        }
        const out = leader.propose(data.command || `tx-${Date.now()}`);
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(out));
      });
      return;
    }

    if (req.method === 'POST' && url.pathname === '/api/chaos') {
      let body = '';
      req.on('data', (c) => (body += c));
      req.on('end', () => {
        const { action, nodeId, minLagMs, maxLagMs, dropRate } = JSON.parse(body || '{}');
        if (action === 'kill-leader') {
          const leader = cluster.nodes.find((n) => n.alive && n.role === 'LEADER');
          if (leader) leader.stop();
        } else if (action === 'compact') {
          for (const n of cluster.nodes) if (n.alive) n.compactSnapshot();
        } else if (action === 'revive-all') {
          cluster.bus.heal();
          for (const n of cluster.nodes) if (!n.alive) n.start();
        } else if (action === 'partition' && nodeId) {
          cluster.bus.isolate(nodeId);
        } else if (action === 'lag') {
          cluster.bus.setLag(
            Number(minLagMs ?? 120),
            Number(maxLagMs ?? 450),
            Number(dropRate ?? 0.25)
          );
        } else if (action === 'heal-lag') {
          cluster.bus.setLag(5, 25, 0.02);
          cluster.bus.heal();
        }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify(cluster.snapshot()));
      });
      return;
    }

    const html = fs.readFileSync(path.join(ROOT, 'public/index.html'), 'utf8');
    res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
    res.end(html);
  });

  server.listen(port, () => {
    console.log(`ARNAB x LAG v2.0 (InstallSnapshot + SVG Topology) running on http://localhost:${port}`);
  });
}
