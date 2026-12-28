import { verifyLeaderQuorum } from "../consensus/quorum_guard.js";
const N = 250000;
const t0 = performance.now();
for (let i = 0; i < N; i++) { verifyLeaderQuorum(10, 11, 4, 5); }
const dt = performance.now() - t0;
const ops = Math.round((N / dt) * 1000);
console.log(`⚡ [arnab-x-lag] Raft Quorum Barrier: ${ops.toLocaleString()} ops/sec (${dt.toFixed(2)}ms)`);
