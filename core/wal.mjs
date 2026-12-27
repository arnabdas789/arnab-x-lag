import fs from 'node:fs';
import crypto from 'node:crypto';

function crc32(str) {
  return crypto.createHash('sha256').update(str).digest('hex').slice(0, 8);
}

export class WriteAheadLog {
  constructor(filePath = null) {
    this.filePath = filePath;
    this.entries = [];
    if (filePath && fs.existsSync(filePath)) {
      this.recover();
    }
  }

  append(entry) {
    const record = {
      index: this.entries.length + 1,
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
    if (index <= 1) {
      this.entries = [];
    } else {
      this.entries = this.entries.slice(0, index - 1);
    }
    if (this.filePath) {
      const raw = this.entries
        .map((r) => {
          const p = JSON.stringify(r);
          return `${crc32(p)}|${p}`;
        })
        .join('\n');
      fs.writeFileSync(this.filePath, raw ? raw + '\n' : '', 'utf8');
    }
  }

  recover() {
    const raw = fs.readFileSync(this.filePath, 'utf8');
    this.entries = [];
    for (const line of raw.split('\n')) {
      if (!line.trim()) continue;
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
    return this.entries.length;
  }

  lastTerm() {
    return this.entries.length > 0 ? this.entries[this.entries.length - 1].term : 0;
  }

  get(index) {
    return this.entries[index - 1] || null;
  }
}
