import java.io.IOException;
import java.rmi.RemoteException;
import java.util.Map;
import java.util.Objects;

public final class RaftNode {

    public enum Role {
        FOLLOWER,
        CANDIDATE,
        LEADER
    }

    private final int replicaId;
    private final int partitionId;
    private final int replicaCount;

    private final RaftLog raftLog;
    private final RaftStateStore stateStore;

    /*
     * Remote peers indexed by replica ID.
     * This map must contain the other replicas in this partition.
     */
    private volatile Map<Integer, RaftPeer> peers;

    private volatile Role role = Role.FOLLOWER;
    private volatile int leaderId = -1;

    public RaftNode(
            int replicaId,
            int partitionId,
            int replicaCount,
            RaftLog raftLog,
            RaftStateStore stateStore,
            Map<Integer, RaftPeer> peers
    ) {
        if (replicaCount < 1) {
            throw new IllegalArgumentException("Invalid replica count");
        }

        if (replicaId < 0 || replicaId >= replicaCount) {
            throw new IllegalArgumentException("Invalid replica ID");
        }

        if (partitionId < 0) {
            throw new IllegalArgumentException("Invalid partition ID");
        }

        this.replicaId = replicaId;
        this.partitionId = partitionId;
        this.replicaCount = replicaCount;

        this.raftLog = Objects.requireNonNull(raftLog);
        this.stateStore = Objects.requireNonNull(stateStore);
        this.peers = Map.copyOf(peers);
    }

    public int replicaId() {
        return replicaId;
    }

    public int partitionId() {
        return partitionId;
    }

    public Role role() {
        return role;
    }

    public int leaderId() {
        return leaderId;
    }

    public synchronized long currentTerm() {
        return stateStore.currentTerm();
    }

    /**
     * Handles a RequestVote RPC from another replica.
     */
    public synchronized RequestVoteResult requestVote(RequestVoteArgs args) throws RemoteException {
        if (args.candidateId() >= replicaCount) {
            return new RequestVoteResult(
                    stateStore.currentTerm(),
                    false
            );
        }

        try {
            // Reject requests from older terms.
            if (args.term() < stateStore.currentTerm()) {
                return new RequestVoteResult(
                        stateStore.currentTerm(),
                        false
                );
            }

            // A newer term means we must become a follower.
            if (args.term() > stateStore.currentTerm()) {
                stateStore.setCurrentTerm(args.term());

                role = Role.FOLLOWER;
                leaderId = -1;
            }

            // Check whether the candidate's log is at least as up-to-date.
            long localLastTerm = raftLog.lastTerm();
            long localLastIndex = raftLog.lastIndex();

            boolean candidateLogIsUpToDate =
                    args.lastLogTerm() > localLastTerm
                            ||
                            (args.lastLogTerm() == localLastTerm
                                    && args.lastLogIndex() >= localLastIndex);

            if (!candidateLogIsUpToDate) {
                return new RequestVoteResult(
                        stateStore.currentTerm(),
                        false
                );
            }

            int votedFor = stateStore.votedFor();

            // We may vote if we have not voted yet,
            // or if we already voted for this candidate.
            if (votedFor == -1 || votedFor == args.candidateId()) {

                // Persist the vote before granting it.
                stateStore.setVotedFor(args.candidateId());

                role = Role.FOLLOWER;
                leaderId = -1;

                Log.info(
                        "Replica %d partition %d voted for replica %d in term %d",
                        replicaId,
                        partitionId,
                        args.candidateId(),
                        stateStore.currentTerm()
                );

                return new RequestVoteResult(
                        stateStore.currentTerm(),
                        true
                );
            }

            return new RequestVoteResult(
                    stateStore.currentTerm(),
                    false
            );

        } catch (IOException e) {
            throw new RemoteException(
                    "Could not persist Raft voting state", e
            );
        }
    }

    /**
     * Starts a new election.
     *
     * This method is called locally when the election timeout expires.
     * For now, you can call it manually in a test.
     */
    public boolean startElection() {

        final long electionTerm;
        final RequestVoteArgs args;

        synchronized (this) {

            try {
                electionTerm = stateStore.currentTerm() + 1;

                // Starting a new term resets the previous vote.
                stateStore.setCurrentTerm(electionTerm);

                // Vote for ourselves first.
                stateStore.setVotedFor(replicaId);

            } catch (IOException e) {
                throw new IllegalStateException(
                        "Could not persist election state", e
                );
            }

            role = Role.CANDIDATE;
            leaderId = -1;

            args = new RequestVoteArgs(
                    electionTerm,
                    replicaId,
                    raftLog.lastIndex(),
                    raftLog.lastTerm()
            );
        }

        int votesReceived = 1; // Our own vote.

        Log.info(
                "Replica %d partition %d starts election for term %d",
                replicaId,
                partitionId,
                electionTerm
        );

        // Ask every other replica for its vote.
        for (Map.Entry<Integer, RaftPeer> entry : peers.entrySet()) {

            int peerId = entry.getKey();
            RaftPeer peer = entry.getValue();

            if (peerId == replicaId) {
                continue;
            }

            try {
                RequestVoteResult result = peer.requestVote(args);

                synchronized (this) {

                    // Another election or a higher term may have
                    // superseded this one while the RPC was in flight.
                    if (stateStore.currentTerm() != electionTerm
                            || role != Role.CANDIDATE) {
                        return false;
                    }

                    // A peer with a newer term means we are outdated.
                    if (result.term() > stateStore.currentTerm()) {
                        try {
                            stateStore.setCurrentTerm(result.term());
                        } catch (IOException e) {
                            throw new RemoteException("Failed to persist higher term", e);
                        }


                        role = Role.FOLLOWER;
                        leaderId = -1;

                        return false;
                    }

                    if (result.voteGranted()) {
                        votesReceived++;
                    }
                }

                Log.info(
                        "Replica %d received vote response from replica %d: %s",
                        replicaId,
                        peerId,
                        result.voteGranted()
                );

            } catch (RemoteException e) {
                Log.info(
                        "Replica %d could not contact replica %d for partition %d",
                        replicaId,
                        peerId,
                        partitionId
                );
            }
        }

        synchronized (this) {

            if (stateStore.currentTerm() != electionTerm
                    || role != Role.CANDIDATE) {
                return false;
            }

            int majority = replicaCount / 2 + 1;

            if (votesReceived >= majority) {

                role = Role.LEADER;
                leaderId = replicaId;

                Log.info(
                        "Replica %d is LEADER for partition %d in term %d (%d/%d votes)",
                        replicaId,
                        partitionId,
                        electionTerm,
                        votesReceived,
                        replicaCount
                );

                return true;
            }

            Log.info(
                    "Replica %d lost election for partition %d: %d/%d votes",
                    replicaId,
                    partitionId,
                    votesReceived,
                    replicaCount
            );

            return false;
        }
    }

    public synchronized void setPeers(Map<Integer, RaftPeer> peers) {
        this.peers = Map.copyOf(peers);
    }

    public void close() throws IOException {
        raftLog.close();
        stateStore.close();
    }
}
