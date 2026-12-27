import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { WriteAheadLog } from '../core/wal.mjs';
import { createCluster } from '../core/server.mjs';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

test('WriteAheadLog persists entries with checksums and detects corruption on recovery', () => {
  const tmpFile = path.join(os.tmpdir(), `arnab-wal-${Date.now()}.log`);
  const wal = new WriteAheadLog(tmpFile);
  wal.append({ term: 1, command: 'INIT_CLUSTER' });
  wal.append({ term: 2, command: 'TX_ALPHA' });
  fs.appendFileSync(tmpFile, 'deadbeef|{"index":3,"term":2,"command":"CORRUPTED"}\n');

  const recovered = new WriteAheadLog(tmpFile);
  assert.equal(recovered.lastIndex(), 2);
  assert.equal(recovered.get(2).command, 'TX_ALPHA');
  fs.unlinkSync(tmpFile);
});

test('5-node Raft cluster elects a single leader, replicates log, and fails over when leader dies', async () => {
  const cluster = createCluster(['n1', 'n2', 'n3', 'n4', 'n5']);
  try {
    await sleep(650);
    const leaders = cluster.nodes.filter((n) => n.alive && n.role === 'LEADER');
    assert.equal(leaders.length, 1);

    const firstLeader = leaders[0];
    const res = firstLeader.propose('DEPLOY_V1');
    assert.equal(res.ok, true);

    await sleep(250);
    assert.ok(firstLeader.commitIndex >= 1);

    // Kill leader and verify automatic failover election
    firstLeader.stop();
    await sleep(750);
    const newLeaders = cluster.nodes.filter((n) => n.alive && n.role === 'LEADER');
    assert.equal(newLeaders.length, 1);
    assert.notEqual(newLeaders[0].id, firstLeader.id);
  } finally {
    cluster.shutdown();
  }
});
