export function verifyLeaderQuorum(currentTerm, candidateTerm, votesReceived, clusterSize) {
  if (candidateTerm < currentTerm) {
    throw new Error("RAFT_ERR_STALE_TERM: Rejecting stale leader term");
  }
  const quorum = Math.floor(clusterSize / 2) + 1;
  if (votesReceived < quorum) {
    throw new Error(`RAFT_ERR_NO_QUORUM: Need ${quorum}/${clusterSize} votes, got ${votesReceived}`);
  }
  return { term: candidateTerm, quorumReached: true };
}
