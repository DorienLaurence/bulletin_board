import java.io.IOException;
import java.rmi.RemoteException;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadLocalRandom;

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

    private final Map<Integer, Long> nextIndex = new HashMap<>();
    private final Map<Integer, Long> matchIndex = new HashMap<>();

    private long commitIndex = 0;
    private long lastApplied = 0;

    private CommittedCommandApplier commandApplier;

    private final RaftProgressStore progressStore;

    private final Object proposalLock = new Object();

    private volatile CommandValidator commandValidator = command -> true;

    private static final long HEARTBEAT_INTERVAL_MS = 100;
    private static final long ELECTION_TIMEOUT_MIN_MS = 450;
    private static final long ELECTION_TIMEOUT_MAX_MS = 750;
    private static final long TIMER_CHECK_INTERVAL_MS = 25;

    private final ScheduledExecutorService timerExecutor;

    private boolean timersStarted = false;

    private volatile long electionDeadlineNanos;
    private volatile long heartbeatDeadlineNanos;


    public RaftNode(
            int replicaId,
            int partitionId,
            int replicaCount,
            RaftLog raftLog,
            RaftStateStore stateStore,
            RaftProgressStore progressStore,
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

        this.progressStore = Objects.requireNonNull(progressStore);
        this.commitIndex = progressStore.commitIndex();
        this.lastApplied = progressStore.lastApplied();

        ThreadFactory threadFactory = task -> {
            Thread thread = new Thread(
                    task,
                    "raft-timer-p" + partitionId + "-r" + replicaId
            );
            thread.setDaemon(true);
            return thread;
        };

        this.timerExecutor = Executors.newScheduledThreadPool(
                2,
                threadFactory
        );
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
        if (args.candidateId() < 0 || args.candidateId() >= replicaCount) {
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

                resetElectionDeadline();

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


    public boolean startElection() throws RemoteException {
        return startElection(false);
    }

    private boolean startElection(boolean requireExpiredDeadline) throws RemoteException {

        final long electionTerm;
        final RequestVoteArgs args;

        synchronized (this) {

            // A heartbeat may have arrived after the timeout checker
            // detected expiration. Recheck while holding the node lock.
            if (requireExpiredDeadline &&
                    (!timersStarted
                            || role == Role.LEADER
                            || System.nanoTime() < electionDeadlineNanos)) {
                return false;
            }

            try {
                electionTerm = stateStore.currentTerm() + 1;

                stateStore.setCurrentTerm(electionTerm);
                stateStore.setVotedFor(replicaId);

            } catch (IOException e) {
                throw new IllegalStateException(
                        "Could not persist election state", e
                );
            }

            role = Role.CANDIDATE;
            leaderId = -1;

            resetElectionDeadline();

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

                        resetElectionDeadline();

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


        boolean elected = false;

        synchronized (this) {

            if (stateStore.currentTerm() != electionTerm
                    || role != Role.CANDIDATE) {
                return false;
            }

            int majority = replicaCount / 2 + 1;

            if (votesReceived >= majority) {

                role = Role.LEADER;
                leaderId = replicaId;

                heartbeatDeadlineNanos = System.nanoTime();

                long initialNextIndex = raftLog.lastIndex() + 1;

                nextIndex.clear();
                matchIndex.clear();

                for (int peerId : peers.keySet()) {
                    if (peerId == replicaId) {
                        continue;
                    }

                    nextIndex.put(peerId, initialNextIndex);
                    matchIndex.put(peerId, 0L);
                }

                Log.info(
                        "Replica %d is LEADER for partition %d in term %d (%d/%d votes)",
                        replicaId,
                        partitionId,
                        electionTerm,
                        votesReceived,
                        replicaCount
                );

                elected = true;

            } else {

                Log.info(
                        "Replica %d lost election for partition %d: %d/%d votes",
                        replicaId,
                        partitionId,
                        votesReceived,
                        replicaCount
                );
            }
        }

        // Important: send the heartbeat outside the synchronized block.
        if (elected) {
            sendHeartbeat();
        }

        return elected;

    }


    public synchronized AppendEntriesResult appendEntries(AppendEntriesArgs args) throws RemoteException {

        try {
            long currentTerm = stateStore.currentTerm();

            // Reject requests from an older-term leader.
            if (args.term() < currentTerm) {
                return new AppendEntriesResult(currentTerm, false);
            }

            // A newer term must be persisted before responding.
            if (args.term() > currentTerm) {
                stateStore.setCurrentTerm(args.term());
            }

            // Reject invalid leader IDs.
            if (args.leaderId() < 0 || args.leaderId() >= replicaCount) {
                return new AppendEntriesResult(
                        stateStore.currentTerm(),
                        false
                );
            }

            // A valid AppendEntries request establishes the leader
            // for this term, even if the log consistency check fails.
            role = Role.FOLLOWER;
            leaderId = args.leaderId();

            // Reset for both data replication and empty heartbeats.
            resetElectionDeadline();

            // Check whether our log contains the preceding entry.
            if (args.prevLogIndex() > raftLog.lastIndex()) {
                return new AppendEntriesResult(
                        stateStore.currentTerm(), false);
            }

            long localPrevTerm = raftLog.termAt(args.prevLogIndex());

            if (localPrevTerm != args.prevLogTerm()) {
                return new AppendEntriesResult(
                        stateStore.currentTerm(), false);
            }

            // Validate and append incoming entries.
            boolean replacingSuffix = false;

            long expectedIndex = args.prevLogIndex() + 1;

            for (RaftLog.LogEntry entry : args.entries()) {
                if (entry.index() != expectedIndex) {
                    return new AppendEntriesResult(
                            stateStore.currentTerm(), false);
                }

                expectedIndex++;

                if (!replacingSuffix &&
                        entry.index() <= raftLog.lastIndex()) {

                    RaftLog.LogEntry localEntry =
                            raftLog.entryAt(entry.index());

                    if (entry.index() <= commitIndex) {
                        throw new RemoteException(
                                "Raft consistency violation: attempted to overwrite committed entry "
                                        + entry.index()
                        );
                    }

                    // Same index but different term: remove the
                    // conflicting entry and everything after it.
                    if (localEntry.term() != entry.term()) {
                        raftLog.truncateFrom(entry.index());
                        replacingSuffix = true;
                    } else {
                        // Same index and term: retain the existing entry.
                        continue;
                    }
                } else {
                    replacingSuffix = true;
                }

                if (entry.index() != raftLog.lastIndex() + 1) {
                    return new AppendEntriesResult(
                            stateStore.currentTerm(), false);
                }

                raftLog.append(entry.term(), entry.command());
            }

            // Apply the leader's commit information.
            // A follower cannot commit beyond its own last log index.
            long newCommitIndex = Math.min(
                    args.leaderCommit(),
                    raftLog.lastIndex()
            );

            if (newCommitIndex > commitIndex) {
                progressStore.setCommitIndex(newCommitIndex);
                commitIndex = newCommitIndex;
                applyCommittedEntries();
            }

            return new AppendEntriesResult(stateStore.currentTerm(), true);

        } catch (IOException e) {
            throw new RemoteException("AppendEntries failed", e);
        }
    }


    public void sendHeartbeat() throws RemoteException {

        synchronized (proposalLock) {

            Map<Integer, RaftPeer> peerSnapshot;

            synchronized (this) {
                if (role != Role.LEADER) {
                    return;
                }

                peerSnapshot = peers;
            }

            for (Map.Entry<Integer, RaftPeer> entry :
                    peerSnapshot.entrySet()) {

                int peerId = entry.getKey();

                if (peerId == replicaId) {
                    continue;
                }

                try {
                    boolean success =
                            replicateToPeer(peerId, entry.getValue());

                    Log.info(
                            "Replication/heartbeat to replica %d: %s",
                            peerId,
                            success
                    );

                } catch (RemoteException e) {
                    Log.info(
                            "Could not contact replica %d for partition %d",
                            peerId,
                            partitionId
                    );
                }
            }
        }
    }

    private boolean replicateToPeer(int peerId, RaftPeer peer) throws RemoteException {

        // Retry with progressively earlier previous-log positions.
        while (true) {
            final long term;
            final long next;
            final long prevIndex;
            final long prevTerm;
            final List<RaftLog.LogEntry> entries;

            synchronized (this) {
                if (role != Role.LEADER) {
                    return false;
                }

                term = stateStore.currentTerm();

                Long currentNext = nextIndex.get(peerId);
                if (currentNext == null) {
                    return false;
                }

                next = currentNext;
                prevIndex = next - 1;
                prevTerm = raftLog.termAt(prevIndex);

                if (prevTerm < 0) {
                    return false;
                }

                entries = raftLog.entriesFrom(next);
            }

            long leaderCommit;

            synchronized (this) {
                leaderCommit = commitIndex;
            }

            AppendEntriesArgs args = new AppendEntriesArgs(
                    term,
                    replicaId,
                    prevIndex,
                    prevTerm,
                    entries,
                    leaderCommit
            );

            long rpcStarted = System.nanoTime();
            AppendEntriesResult result = peer.appendEntries(args);
            long rpcMillis = TimeUnit.NANOSECONDS.toMillis(
                    System.nanoTime() - rpcStarted
            );

            Log.info(
                    "AppendEntries RPC to replica %d took %d ms; success=%s, responseTerm=%d",
                    peerId,
                    rpcMillis,
                    result.success(),
                    result.term()
            );
            synchronized (this) {
                // Another RPC may have caused us to step down.
                if (stateStore.currentTerm() != term ||
                        role != Role.LEADER) {
                    return false;
                }

                // A follower with a newer term takes precedence.
                if (result.term() > term) {
                    try {
                        stateStore.setCurrentTerm(result.term());
                    } catch (IOException e) {
                        throw new RemoteException(
                                "Could not persist newer term", e);
                    }

                    role = Role.FOLLOWER;
                    leaderId = -1;
                    resetElectionDeadline();
                    return false;
                }

                if (result.success()) {
                    long replicatedIndex = prevIndex + entries.size();

                    matchIndex.put(peerId, Math.max(matchIndex.getOrDefault(peerId, 0L), replicatedIndex));
                    nextIndex.put(peerId, replicatedIndex + 1);

                    Log.info(
                            "Replica %d replicated through index %d to replica %d",
                            replicaId,
                            replicatedIndex,
                            peerId
                    );

                    return true;
                }

                // The follower's log did not match.
                // Back up and retry with an earlier previous entry.
                long current = nextIndex.get(peerId);

                if (current <= 1) {
                    return false;
                }

                nextIndex.put(peerId, current - 1);
            }
        }
    }


    private synchronized void applyCommittedEntries() throws RemoteException {

        if (commitIndex > raftLog.lastIndex()) {
            throw new RemoteException("Persisted commit index exceeds Raft log length");
        }

        if (commandApplier == null) {
            throw new RemoteException("No committed-command applier configured for partition " + partitionId);
        }

        while (lastApplied < commitIndex) {

            long next = lastApplied + 1;

            RaftLog.LogEntry entry = raftLog.entryAt(next);

            if (entry == null) {
                throw new RemoteException(
                        "Missing Raft log entry at index " + next
                );
            }

            try {
                commandApplier.apply(next, entry.command());

                progressStore.setLastApplied(next);
                lastApplied = next;

                System.out.println(
                        "Replica " + replicaId
                                + " applied committed entry " + lastApplied
                                + " for partition " + partitionId
                );

            } catch (Exception e) {
                throw new RemoteException(
                        "Failed to apply committed entry " + next,
                        e
                );
            }
        }
    }



    private synchronized boolean advanceCommitIndex() throws RemoteException {

        if (role != Role.LEADER) {
            return false;
        }

        long currentTerm = stateStore.currentTerm();
        long lastLogIndex = raftLog.lastIndex();

        // Search backwards for the highest index that can be committed.
        for (long index = lastLogIndex; index > commitIndex; index--) {

            // Raft rule: a leader directly commits an entry from
            // its current term only after replication to a majority.
            if (raftLog.termAt(index) != currentTerm) {
                continue;
            }

            int replicatedCount = 1; // The leader itself.

            for (long peerMatchIndex : matchIndex.values()) {
                if (peerMatchIndex >= index) {
                    replicatedCount++;
                }
            }

            int majority = replicaCount / 2 + 1;

            if (replicatedCount >= majority) {
                try {
                    progressStore.setCommitIndex(index);
                    commitIndex = index;

                    System.out.println(
                            "Replica " + replicaId
                                    + " committed through index " + commitIndex
                    );

                    applyCommittedEntries();
                    return true;
                } catch (IOException e) {
                    throw new RuntimeException("Could not persist commit index", e);
                }
            }
        }

        return false;
    }


    public boolean proposeCommand(RaftCommand command)
            throws RemoteException {

        return proposeCommand(
                command,
                () -> commandValidator.validate(command)
        );
    }

    public boolean proposeCommand(
            RaftCommand command,
            CommandPrecondition precondition
    ) throws RemoteException {

        Objects.requireNonNull(command);
        Objects.requireNonNull(precondition);

        synchronized (proposalLock) {

            final long proposedIndex;

            /*
             * Validate and append locally.
             *
             * proposalLock serializes client proposals so that an ACK
             * validation cannot race with another proposal on this node.
             */
            synchronized (this) {

                if (role != Role.LEADER) {
                    throw new RemoteException(
                            "Replica " + replicaId
                                    + " is not leader for partition "
                                    + partitionId
                                    + "; known leader is " + leaderId
                    );
                }

                try {
                    if (!precondition.test()) {
                        return false;
                    }

                    raftLog.append(
                            stateStore.currentTerm(),
                            command
                    );

                    proposedIndex = raftLog.lastIndex();

                    Log.info(
                            "Replica %d appended client command at index %d for partition %d",
                            replicaId,
                            proposedIndex,
                            partitionId
                    );

                } catch (RemoteException e) {
                    throw e;
                } catch (Exception e) {
                    throw new RemoteException(
                            "Could not validate or append client command",
                            e
                    );
                }
            }

            boolean committed;

            /*
             * Replicate the entry to the other replicas.
             */
            for (Map.Entry<Integer, RaftPeer> entry : peers.entrySet()) {

                int peerId = entry.getKey();

                if (peerId == replicaId) {
                    continue;
                }

                try {
                    replicateToPeer(peerId, entry.getValue());

                } catch (RemoteException e) {
                    Log.info(
                            "Replica %d could not replicate command to replica %d",
                            replicaId,
                            peerId
                    );
                }
            }

            /*
             * Check whether a majority has replicated the entry.
             */
            advanceCommitIndex();

            synchronized (this) {
                committed = commitIndex >= proposedIndex;
            }

            if (!committed) {
                throw new RemoteException(
                        "No majority available: command at Raft index "
                                + proposedIndex + " was not committed"
                );
            }

            /*
             * Tell followers that the entry is committed.
             */
            sendHeartbeat();

            Log.info(
                    "Replica %d successfully committed client command at index %d for partition %d",
                    replicaId,
                    proposedIndex,
                    partitionId
            );

            return true;
        }
    }

    public boolean forwardCommand(RaftCommand command) throws RemoteException {

        RaftPeer leaderPeer;
        boolean isLeader;
        int knownLeader;

        synchronized (this) {
            isLeader = role == Role.LEADER;
            knownLeader = leaderId;
            leaderPeer = peers.get(knownLeader);
        }

        if (isLeader) {
            return proposeCommand(command);
        }

        if (knownLeader < 0 || leaderPeer == null) {
            throw new RemoteException(
                    "Leader unknown for partition " + partitionId
            );
        }

        return leaderPeer.submitCommand(command);
    }

    /**
     * Starts automatic election-timeout and heartbeat processing.
     *
     * Call this only after peer discovery has completed and setPeers()
     * has installed the peers for this partition.
     */
    public synchronized void start() {
        if (timersStarted) {
            return;
        }

        timersStarted = true;

        resetElectionDeadline();

        heartbeatDeadlineNanos =
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(
                        HEARTBEAT_INTERVAL_MS
                );

        timerExecutor.scheduleAtFixedRate(
                this::checkElectionTimeout,
                TIMER_CHECK_INTERVAL_MS,
                TIMER_CHECK_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );

        timerExecutor.scheduleAtFixedRate(
                this::checkHeartbeatTimeout,
                TIMER_CHECK_INTERVAL_MS,
                TIMER_CHECK_INTERVAL_MS,
                TimeUnit.MILLISECONDS
        );

        Log.info(
                "Started Raft timers for replica %d partition %d",
                replicaId,
                partitionId
        );
    }

    private void resetElectionDeadline() {
        long timeout = ThreadLocalRandom.current().nextLong(
                ELECTION_TIMEOUT_MIN_MS,
                ELECTION_TIMEOUT_MAX_MS + 1
        );

        electionDeadlineNanos =
                System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);
    }

    private void checkElectionTimeout() {
        boolean timeoutExpired;

        synchronized (this) {
            timeoutExpired =
                    timersStarted
                            && role != Role.LEADER
                            && System.nanoTime() >= electionDeadlineNanos;
        }

        if (timeoutExpired) {
            try {
                Log.info(
                        "Election timeout on replica %d partition %d",
                        replicaId,
                        partitionId
                );

                startElection(true);

            } catch (Exception e) {
                Log.info(
                        "Election attempt failed on replica %d partition %d: %s",
                        replicaId,
                        partitionId,
                        e.getMessage()
                );
            }
        }
    }


    private void checkHeartbeatTimeout() {
        boolean heartbeatDue = false;

        synchronized (this) {
            if (role == Role.LEADER
                    && timersStarted
                    && System.nanoTime() >= heartbeatDeadlineNanos) {

                heartbeatDeadlineNanos =
                        System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(
                                HEARTBEAT_INTERVAL_MS
                        );

                heartbeatDue = true;
            }
        }

        if (heartbeatDue) {
            try {
                sendHeartbeat();
            } catch (Exception e) {
                Log.info(
                        "Heartbeat failed on replica %d partition %d: %s",
                        replicaId,
                        partitionId,
                        e.getMessage()
                );
            }
        }
    }


    public synchronized void setCommandApplier(CommittedCommandApplier commandApplier) throws RemoteException {

        this.commandApplier = Objects.requireNonNull(commandApplier);
        applyCommittedEntries();
    }

    public synchronized void setPeers(Map<Integer, RaftPeer> peers) {
        this.peers = Map.copyOf(peers);
    }

    public synchronized void setCommandValidator(
            CommandValidator validator
    ) {
        this.commandValidator = Objects.requireNonNull(validator);
    }

    public synchronized long commitIndex() {
        return commitIndex;
    }

    public synchronized long lastApplied() {
        return lastApplied;
    }

    public void close() throws IOException {
        timerExecutor.shutdownNow();
        IOException failure = null;

        try {
            raftLog.close();
        } catch (IOException e) {
            failure = e;
        }

        try {
            stateStore.close();
        } catch (Exception e) {
            if (failure == null) {
                failure = new IOException(e);
            } else {
                failure.addSuppressed(e);
            }
        }

        progressStore.close();

        if (failure != null) {
            throw failure;
        }
    }


    // FIXME: temporary method!
    public int replicateCommandForTest(RaftCommand command)
            throws RemoteException {

        synchronized (this) {
            if (role != Role.LEADER) {
                throw new IllegalStateException(
                        "Only the leader can replicate commands");
            }

            try {
                // Persist the entry locally first.
                raftLog.append(stateStore.currentTerm(), command);

                Log.info(
                        "Leader appended test command at index %d",
                        raftLog.lastIndex()
                );

            } catch (IOException e) {
                throw new RemoteException(
                        "Could not append command to local Raft log", e);
            }
        }

        int replicasWithEntry = 1; // Leader has the entry.

        for (Map.Entry<Integer, RaftPeer> entry : peers.entrySet()) {
            if (entry.getKey() == replicaId) {
                continue;
            }

            try {
                if (replicateToPeer(entry.getKey(), entry.getValue())) {
                    replicasWithEntry++;
                }
            } catch (RemoteException e) {
                Log.info(
                        "Could not replicate to replica %d",
                        entry.getKey()
                );
            }
        }

        boolean committed = advanceCommitIndex();

        if (committed) {
            Log.info(
                    "Leader committed test command at index %d",
                    raftLog.lastIndex()
            );

            // Send the updated leaderCommit to followers.
            sendHeartbeat();
        } else {
            Log.info("Test command was replicated but not committed");
        }

        Log.info(
                "Test command replicated to %d/%d replicas",
                replicasWithEntry,
                replicaCount
        );

        return replicasWithEntry;
    }
}
