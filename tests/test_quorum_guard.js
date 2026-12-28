import assert from "node:assert/strict";
import { verifyLeaderQuorum } from "../consensus/quorum_guard.js";

assert.deepEqual(verifyLeaderQuorum(4, 5, 3, 5), { term: 5, quorumReached: true });
assert.throws(() => verifyLeaderQuorum(5, 4, 4, 5), /STALE_TERM/);
assert.throws(() => verifyLeaderQuorum(5, 6, 2, 5), /NO_QUORUM/);
console.log("✅ [PASS] arnab-x-lag Issue #02 (Raft Split-Brain Quorum Guard) Verified!");
