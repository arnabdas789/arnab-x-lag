import { WriteAheadLog } from './wal.mjs';

export class RaftNode {
  constructor({ id, peers, bus, walPath = null, electionBaseMs = 180 }) {
    this.id = id;
    this.peers = peers.filter((p) => p !== id);
    this.bus = bus;
    this.wal = new WriteAheadLog(walPath);

    this.currentTerm = this.wal.lastTerm();
    this.votedFor = null;
    this.role = 'FOLLOWER';
    this.leaderId = null;
    this.alive = true;

    this.commitIndex = this.wal.snapshotIndex;
    this.stateMachine = [...this.wal.snapshotState];
    this.nextIndex = new Map();
    this.matchIndex = new Map();
    this.votesReceived = new Set();

    this.electionBaseMs = electionBaseMs;
    this.electionTimer = null;
    this.heartbeatTimer = null;
  }

  start() {
    this.alive = true;
    this.resetElectionTimer();
  }

  stop() {
    this.alive = false;
    clearTimeout(this.electionTimer);
    clearInterval(this.heartbeatTimer);
  }

  resetElectionTimer() {
    clearTimeout(this.electionTimer);
    if (!this.alive) return;
    const timeout = this.electionBaseMs + Math.floor(Math.random() * this.electionBaseMs);
    this.electionTimer = setTimeout(() => this.startElection(), timeout);
  }

  stepDown(newTerm) {
    this.currentTerm = newTerm;
    this.role = 'FOLLOWER';
    this.votedFor = null;
    clearInterval(this.heartbeatTimer);
    this.resetElectionTimer();
  }

  startElection() {
    if (!this.alive) return;
    this.role = 'CANDIDATE';
    this.currentTerm += 1;
    this.votedFor = this.id;
    this.leaderId = null;
    this.votesReceived = new Set([this.id]);
    this.resetElectionTimer();

    const quorum = Math.floor((this.peers.length + 1) / 2) + 1;
    if (this.votesReceived.size >= quorum) {
      this.becomeLeader();
      return;
    }

    for (const peer of this.peers) {
      this.bus.send(this.id, peer, 'RequestVote', {
        term: this.currentTerm,
        candidateId: this.id,
        lastLogIndex: this.wal.lastIndex(),
        lastLogTerm: this.wal.lastTerm(),
      });
    }
  }

  becomeLeader() {
    if (!this.alive || this.role !== 'CANDIDATE') return;
    this.role = 'LEADER';
    this.leaderId = this.id;
    clearTimeout(this.electionTimer);
    for (const peer of this.peers) {
      this.nextIndex.set(peer, this.wal.lastIndex() + 1);
      this.matchIndex.set(peer, 0);
    }
    this.broadcastAppendEntries();
    clearInterval(this.heartbeatTimer);
    this.heartbeatTimer = setInterval(
      () => this.broadcastAppendEntries(),
      Math.floor(this.electionBaseMs / 3)
    );
  }

  propose(command) {
    if (!this.alive || this.role !== 'LEADER') {
      return { ok: false, leaderId: this.leaderId };
    }
    const record = this.wal.append({ term: this.currentTerm, command });
    this.broadcastAppendEntries();
    this.advanceCommitIndex();
    return { ok: true, record };
  }

  compactSnapshot() {
    if (this.commitIndex <= this.wal.snapshotIndex) return false;
    const term = this.wal.termAt(this.commitIndex);
    if (term < 0) return false;
    return this.wal.compact(this.commitIndex, term, this.stateMachine);
  }

  broadcastAppendEntries() {
    if (!this.alive || this.role !== 'LEADER') return;
    for (const peer of this.peers) {
      const nextIdx = this.nextIndex.get(peer) || 1;
      if (nextIdx <= this.wal.snapshotIndex) {
        this.bus.send(this.id, peer, 'InstallSnapshot', {
          term: this.currentTerm,
          leaderId: this.id,
          lastIncludedIndex: this.wal.snapshotIndex,
          lastIncludedTerm: this.wal.snapshotTerm,
          data: this.wal.snapshotState,
        });
        continue;
      }

      const prevIdx = nextIdx - 1;
      const prevTerm = this.wal.termAt(prevIdx);
      const entries = this.wal.sliceFrom(nextIdx);
      this.bus.send(this.id, peer, 'AppendEntries', {
        term: this.currentTerm,
        leaderId: this.id,
        prevLogIndex: prevIdx,
        prevLogTerm: prevTerm,
        entries,
        leaderCommit: this.commitIndex,
      });
    }
  }

  advanceCommitIndex() {
    const quorum = Math.floor((this.peers.length + 1) / 2) + 1;
    for (let idx = this.wal.lastIndex(); idx > this.commitIndex; idx--) {
      const entry = this.wal.get(idx);
      if (!entry || entry.term !== this.currentTerm) continue;
      let count = 1;
      for (const peer of this.peers) {
        if ((this.matchIndex.get(peer) || 0) >= idx) count++;
      }
      if (count >= quorum) {
        this.commitIndex = idx;
        this.applyCommitted();
        break;
      }
    }
  }

  applyCommitted() {
    while (this.stateMachine.length < this.commitIndex) {
      const next = this.wal.get(this.stateMachine.length + 1);
      if (!next) break;
      this.stateMachine.push(next.command);
    }
  }

  onMessage(fromId, type, msg) {
    if (!this.alive) return;
    if (msg.term > this.currentTerm) {
      this.stepDown(msg.term);
    }

    if (type === 'RequestVote') {
      const upToDate =
        msg.lastLogTerm > this.wal.lastTerm() ||
        (msg.lastLogTerm === this.wal.lastTerm() && msg.lastLogIndex >= this.wal.lastIndex());
      const canVote =
        msg.term === this.currentTerm &&
        (this.votedFor === null || this.votedFor === msg.candidateId) &&
        upToDate;
      if (canVote) {
        this.votedFor = msg.candidateId;
        this.resetElectionTimer();
      }
      this.bus.send(this.id, fromId, 'RequestVoteResp', {
        term: this.currentTerm,
        voteGranted: canVote,
      });
      return;
    }

    if (type === 'RequestVoteResp') {
      if (this.role === 'CANDIDATE' && msg.term === this.currentTerm && msg.voteGranted) {
        this.votesReceived.add(fromId);
        const quorum = Math.floor((this.peers.length + 1) / 2) + 1;
        if (this.votesReceived.size >= quorum) {
          this.becomeLeader();
        }
      }
      return;
    }

    if (type === 'InstallSnapshot') {
      if (msg.term < this.currentTerm) {
        this.bus.send(this.id, fromId, 'InstallSnapshotResp', {
          term: this.currentTerm,
          success: false,
          matchIndex: 0,
        });
        return;
      }
      this.role = 'FOLLOWER';
      this.leaderId = msg.leaderId;
      this.resetElectionTimer();

      if (msg.lastIncludedIndex > this.wal.snapshotIndex) {
        this.wal.installSnapshot(msg);
        this.commitIndex = Math.max(this.commitIndex, msg.lastIncludedIndex);
        this.stateMachine = [...msg.data];
        this.applyCommitted();
      }

      this.bus.send(this.id, fromId, 'InstallSnapshotResp', {
        term: this.currentTerm,
        success: true,
        matchIndex: Math.max(this.wal.lastIndex(), msg.lastIncludedIndex),
      });
      return;
    }

    if (type === 'InstallSnapshotResp') {
      if (this.role === 'LEADER' && msg.term === this.currentTerm && msg.success) {
        this.matchIndex.set(fromId, msg.matchIndex);
        this.nextIndex.set(fromId, msg.matchIndex + 1);
        this.advanceCommitIndex();
      }
      return;
    }

    if (type === 'AppendEntries') {
      if (msg.term < this.currentTerm) {
        this.bus.send(this.id, fromId, 'AppendEntriesResp', {
          term: this.currentTerm,
          success: false,
          matchIndex: 0,
        });
        return;
      }
      this.role = 'FOLLOWER';
      this.leaderId = msg.leaderId;
      this.resetElectionTimer();

      if (msg.prevLogIndex > 0) {
        const prevTerm = this.wal.termAt(msg.prevLogIndex);
        if (prevTerm === -1 || prevTerm !== msg.prevLogTerm) {
          this.bus.send(this.id, fromId, 'AppendEntriesResp', {
            term: this.currentTerm,
            success: false,
            matchIndex: 0,
          });
          return;
        }
      }

      if (msg.entries.length > 0) {
        this.wal.truncateFrom(msg.prevLogIndex + 1);
        for (const entry of msg.entries) {
          this.wal.append(entry);
        }
      }

      if (msg.leaderCommit > this.commitIndex) {
        this.commitIndex = Math.min(msg.leaderCommit, this.wal.lastIndex());
        this.applyCommitted();
      }

      this.bus.send(this.id, fromId, 'AppendEntriesResp', {
        term: this.currentTerm,
        success: true,
        matchIndex: this.wal.lastIndex(),
      });
      return;
    }

    if (type === 'AppendEntriesResp') {
      if (this.role === 'LEADER' && msg.term === this.currentTerm) {
        if (msg.success) {
          this.matchIndex.set(fromId, msg.matchIndex);
          this.nextIndex.set(fromId, msg.matchIndex + 1);
          this.advanceCommitIndex();
        } else {
          const cur = this.nextIndex.get(fromId) || 1;
          this.nextIndex.set(fromId, Math.max(1, cur - 1));
        }
      }
    }
  }

  status() {
    return {
      id: this.id,
      role: this.alive ? this.role : 'DEAD',
      term: this.currentTerm,
      leaderId: this.leaderId,
      logLen: this.wal.lastIndex(),
      activeSegments: this.wal.entries.length,
      snapshotIndex: this.wal.snapshotIndex,
      commitIndex: this.commitIndex,
      appliedCount: this.stateMachine.length,
      applied: this.stateMachine.slice(-4),
      isolated: this.bus.partitions.has(this.id),
    };
  }
}
