import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { WriteAheadLog } from '../core/wal.mjs';
import { createCluster } from '../core/server.mjs';

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

test('WriteAheadLog persists entries with checksums, compacts snapshots, and recovers cleanly', () => {
  const tmpFile = path.join(os.tmpdir(), `arnab-wal-${Date.now()}.log`);
  const wal = new WriteAheadLog(tmpFile);
  wal.append({ term: 1, command: 'INIT_CLUSTER' });
  wal.append({ term: 2, command: 'TX_ALPHA' });
  wal.append({ term: 2, command: 'TX_BETA' });
  assert.equal(wal.compact(2, 2, ['INIT_CLUSTER', 'TX_ALPHA']), true);
  assert.equal(wal.entries.length, 1);

  fs.appendFileSync(tmpFile, 'deadbeef|{"index":4,"term":2,"command":"CORRUPTED"}\n');
  const recovered = new WriteAheadLog(tmpFile);
  assert.equal(recovered.snapshotIndex, 2);
  assert.equal(recovered.lastIndex(), 3);
  assert.equal(recovered.get(3).command, 'TX_BETA');
  fs.unlinkSync(tmpFile);
});

test('5-node Raft cluster elects leader, compacts log, catches up partitioned node via InstallSnapshot, and fails over', async () => {
  const cluster = createCluster(['n1', 'n2', 'n3', 'n4', 'n5']);
  try {
    await sleep(650);
    const leaders = cluster.nodes.filter((n) => n.alive && n.role === 'LEADER');
    assert.equal(leaders.length, 1);
    const firstLeader = leaders[0];

    // Partition a follower, commit 5 entries on majority, and compact leader WAL
    const follower = cluster.nodes.find((n) => n.id !== firstLeader.id);
    cluster.bus.isolate(follower.id);

    for (let i = 1; i <= 5; i++) {
      assert.equal(firstLeader.propose(`CMD_${i}`).ok, true);
    }
    await sleep(300);
    assert.ok(firstLeader.commitIndex >= 5);
    assert.equal(firstLeader.compactSnapshot(), true);
    assert.ok(firstLeader.wal.snapshotIndex >= 5);

    // Heal partition and verify lagging follower fast-forwards via InstallSnapshot RPC
    cluster.bus.heal(follower.id);
    await sleep(400);
    assert.equal(follower.wal.snapshotIndex, firstLeader.wal.snapshotIndex);
    assert.equal(follower.stateMachine.length, firstLeader.stateMachine.length);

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
