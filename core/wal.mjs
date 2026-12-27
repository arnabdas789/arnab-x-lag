import fs from 'node:fs';
import crypto from 'node:crypto';

function crc32(str) {
  return crypto.createHash('sha256').update(str).digest('hex').slice(0, 8);
}

export class WriteAheadLog {
  constructor(filePath = null) {
    this.filePath = filePath;
    this.snapshotIndex = 0;
    this.snapshotTerm = 0;
    this.snapshotState = [];
    this.entries = [];
    if (filePath && fs.existsSync(filePath)) {
      this.recover();
    }
  }

  append(entry) {
    const nextIdx = this.lastIndex() + 1;
    const record = {
      index: nextIdx,
      term: entry.term,
      command: entry.command,
      ts: Date.now(),
    };
    const payload = JSON.stringify(record);
    const frame = `${crc32(payload)}|${payload}\n`;
    if (this.filePath) {
      fs.appendFileSync(this.filePath, frame, 'utf8');
    }
    this.entries.push(record);
    return record;
  }

  truncateFrom(index) {
    if (index <= this.snapshotIndex + 1) {
      this.entries = [];
    } else {
      const keepCount = index - 1 - this.snapshotIndex;
      this.entries = this.entries.slice(0, Math.max(0, keepCount));
    }
    this.rewriteDisk();
  }

  compact(upToIndex, upToTerm, stateSnapshot) {
    if (upToIndex <= this.snapshotIndex) return false;
    const dropCount = Math.min(this.entries.length, upToIndex - this.snapshotIndex);
    this.entries = this.entries.slice(dropCount);
    this.snapshotIndex = upToIndex;
    this.snapshotTerm = upToTerm;
    this.snapshotState = [...stateSnapshot];
    this.rewriteDisk();
    return true;
  }

  installSnapshot({ lastIncludedIndex, lastIncludedTerm, data }) {
    if (lastIncludedIndex <= this.snapshotIndex) return false;
    const retainFrom = lastIncludedIndex - this.snapshotIndex;
    this.entries = retainFrom < this.entries.length ? this.entries.slice(retainFrom) : [];
    this.snapshotIndex = lastIncludedIndex;
    this.snapshotTerm = lastIncludedTerm;
    this.snapshotState = [...data];
    this.rewriteDisk();
    return true;
  }

  rewriteDisk() {
    if (!this.filePath) return;
    const snapHeader = `SNAP|${this.snapshotIndex}|${this.snapshotTerm}|${JSON.stringify(this.snapshotState)}\n`;
    const raw = this.entries
      .map((r) => {
        const p = JSON.stringify(r);
        return `${crc32(p)}|${p}`;
      })
      .join('\n');
    fs.writeFileSync(this.filePath, snapHeader + (raw ? raw + '\n' : ''), 'utf8');
  }

  recover() {
    const raw = fs.readFileSync(this.filePath, 'utf8');
    this.entries = [];
    for (const line of raw.split('\n')) {
      if (!line.trim()) continue;
      if (line.startsWith('SNAP|')) {
        const [, idx, term, stateJson] = line.split('|');
        this.snapshotIndex = Number(idx);
        this.snapshotTerm = Number(term);
        this.snapshotState = JSON.parse(stateJson || '[]');
        continue;
      }
      const sep = line.indexOf('|');
      if (sep === -1) continue;
      const sum = line.slice(0, sep);
      const payload = line.slice(sep + 1);
      if (crc32(payload) === sum) {
        this.entries.push(JSON.parse(payload));
      }
    }
    return this.entries;
  }

  lastIndex() {
    return this.snapshotIndex + this.entries.length;
  }

  lastTerm() {
    if (this.entries.length > 0) return this.entries[this.entries.length - 1].term;
    return this.snapshotTerm;
  }

  get(index) {
    if (index <= this.snapshotIndex || index > this.lastIndex()) return null;
    return this.entries[index - 1 - this.snapshotIndex] || null;
  }

  termAt(index) {
    if (index === 0) return 0;
    if (index === this.snapshotIndex) return this.snapshotTerm;
    const entry = this.get(index);
    return entry ? entry.term : -1;
  }

  sliceFrom(index) {
    const start = Math.max(0, index - 1 - this.snapshotIndex);
    return this.entries.slice(start);
  }
}
