export class ChaosNetworkBus {
  constructor({ dropRate = 0, minLagMs = 5, maxLagMs = 25 } = {}) {
    this.nodes = new Map();
    this.partitions = new Set();
    this.dropRate = dropRate;
    this.minLagMs = minLagMs;
    this.maxLagMs = maxLagMs;
    this.stats = { sent: 0, dropped: 0, delivered: 0, snapshots: 0 };
    this.recentPackets = [];
  }

  register(node) {
    this.nodes.set(node.id, node);
  }

  isolate(nodeId) {
    this.partitions.add(nodeId);
  }

  heal(nodeId = null) {
    if (nodeId) this.partitions.delete(nodeId);
    else this.partitions.clear();
  }

  setLag(minLagMs, maxLagMs, dropRate = this.dropRate) {
    this.minLagMs = minLagMs;
    this.maxLagMs = maxLagMs;
    this.dropRate = dropRate;
  }

  recordPacket(pkt) {
    this.recentPackets.push(pkt);
    if (this.recentPackets.length > 24) this.recentPackets.shift();
  }

  send(fromId, toId, type, payload) {
    this.stats.sent++;
    if (type === 'InstallSnapshot') this.stats.snapshots++;

    if (this.partitions.has(fromId) || this.partitions.has(toId)) {
      this.stats.dropped++;
      this.recordPacket({ from: fromId, to: toId, type, status: 'dropped', ts: Date.now() });
      return;
    }
    if (Math.random() < this.dropRate) {
      this.stats.dropped++;
      this.recordPacket({ from: fromId, to: toId, type, status: 'dropped', ts: Date.now() });
      return;
    }
    const target = this.nodes.get(toId);
    if (!target || !target.alive) {
      this.stats.dropped++;
      return;
    }
    const delay =
      this.minLagMs + Math.floor(Math.random() * Math.max(1, this.maxLagMs - this.minLagMs + 1));
    this.recordPacket({ from: fromId, to: toId, type, status: 'inflight', delay, ts: Date.now() });
    setTimeout(() => {
      if (!target.alive || this.partitions.has(toId)) return;
      this.stats.delivered++;
      target.onMessage(fromId, type, payload);
    }, delay);
  }
}
