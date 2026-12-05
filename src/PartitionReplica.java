import storage.*;

import java.io.IOException;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.*;

/**
 * One local copy of one logical partition.
 *
 * Owns:
 * - the cells belonging to this partition
 * - its WAL
 * - its snapshot
 * - its application sequence
 * - its synchronization lock
 *
 * This class does not know anything about other replicas or Raft yet.
 */
public final class PartitionReplica implements AutoCloseable {

    private static final long SNAPSHOT_THRESHOLD =
            Config.envLong("SNAPSHOT_THRESHOLD", 64L * 1024 * 1024);

    private final int partition;
    private final int partitions;

    private final List<Cell> cells;

    private final WriteAheadLog wal;
    private final SnapshotStore snapshotStore;

    private final Object lock = new Object();

    private long sequence;

    public PartitionReplica(
            int partition,
            int partitions,
            int cellCount,
            Path dataDirectory
    ) throws IOException {

        if (partitions <= 0) {
            throw new IllegalArgumentException(
                    "The number of partitions must be positive");
        }

        if (partition < 0 || partition >= partitions) {
            throw new IllegalArgumentException(
                    "Invalid partition: " + partition);
        }

        if (cellCount <= 0) {
            throw new IllegalArgumentException(
                    "The number of cells must be positive");
        }

        this.partition = partition;
        this.partitions = partitions;

        List<Cell> allocated = new ArrayList<>(cellCount);

        for (int i = 0; i < cellCount; i++) {
            allocated.add(new Cell());
        }

        this.cells = List.copyOf(allocated);

        // Preserve the existing storage filenames and formats.
        Path logPath = dataDirectory.resolve(
                "partition-" + partition + ".wal");

        Path snapshotPath = dataDirectory.resolve(
                "partition-" + partition + ".snapshot");

        this.wal = new WriteAheadLog(logPath);
        this.snapshotStore = new SnapshotStore(snapshotPath);

        boolean initialized = false;

        try {
            recover();
            initialized = true;
        } finally {
            // Do not leak an open WAL if recovery fails.
            if (!initialized) {
                wal.close();
            }
        }

        Path raftLogPath = dataDirectory.resolve("partition-" + partition + "-raft.log");
        Path raftStatePath = dataDirectory.resolve("partition-" + partition + "-raft.state");


        Log.info(
                "PartitionReplica %d/%d ready: %d cells, sequence %d",
                partition,
                partitions,
                cells.size(),
                sequence
        );
    }

    /**
     * Restore the snapshot and replay WAL operations newer than it.
     */
    private void recover() throws IOException {
        Snapshot snapshot = snapshotStore.load();

        if (snapshot != null) {
            restoreSnapshot(snapshot);
        }

        List<Operation> recovered = wal.recover(sequence);

        for (Operation operation : recovered) {
            applyOperation(operation);
            sequence = operation.sequence();
        }

        Log.info(
                "Partition %d recovered at sequence %d",
                partition,
                sequence
        );
    }

    /**
     * Add a message to this partition.
     */
    public void add(
            int index,
            byte[] value,
            byte[] tag,
            byte[] ackHash
    ) throws WrongPartitionException {

        if (value == null) {
            throw new NullPointerException("value mag niet null zijn");
        }

        if (tag == null) {
            throw new NullPointerException("tag mag niet null zijn");
        }

        if (ackHash == null) {
            throw new NullPointerException("ackHash mag niet null zijn");
        }

        if (tag.length != Tags.LENGTH_BYTES
                || ackHash.length != Tags.LENGTH_BYTES) {
            throw new IllegalArgumentException(
                    "Een SHA-256-tag/bevestiging moet 32 bytes bevatten");
        }

        synchronized (lock) {
            Cell cell = cellAt(index);

            UUID id = UUID.randomUUID();

            Operation operation = new Operation(
                    OperationType.ADD,
                    sequence + 1,
                    index,
                    id,
                    value.clone(),
                    tag.clone(),
                    ackHash.clone()
            );

            try {
                wal.append(operation);
            } catch (IOException e) {
                throw new IllegalStateException(
                        "Could not persist ADD operation", e);
            }

            // Preserve the original behavior for this first refactor.
            System.out.println("Plaats message op: " + index);

            cell.add(new Entry(
                    id,
                    value.clone(),
                    tag.clone(),
                    ackHash.clone()
            ));

            sequence++;
            maybeCreateSnapshot();
        }
    }

    /**
     * Read a message from this partition.
     */
    public BulletinBoard.PeekedMessage get(
            int index,
            byte[] token
    ) throws WrongPartitionException {

        System.out.println("Haal message op: " + index);

        byte[] wantedTag = Tags.fromToken(token);

        return cellAt(index).peek(wantedTag).orElse(null);
    }

    /**
     * Acknowledge and remove a message from this partition.
     */
    public boolean ack(
            int index,
            UUID messageId,
            byte[] ackSecret
    ) throws WrongPartitionException {

        if (messageId == null) {
            throw new NullPointerException(
                    "messageId mag niet null zijn");
        }

        if (ackSecret == null) {
            throw new NullPointerException(
                    "ackSecret mag niet null zijn");
        }

        if (ackSecret.length != Tags.LENGTH_BYTES) {
            throw new IllegalArgumentException(
                    "Een bevestigingsgeheim moet 32 bytes bevatten");
        }

        synchronized (lock) {
            Cell cell = cellAt(index);

            byte[] ackHash = Tags.fromToken(ackSecret);

            // Do not write an ACK to the WAL if the message does not exist.
            if (!cell.hasAck(messageId, ackHash)) {
                return false;
            }

            Operation operation = new Operation(
                    OperationType.ACK,
                    sequence + 1,
                    index,
                    messageId,
                    null,
                    null,
                    ackHash.clone()
            );

            try {
                wal.append(operation);
            } catch (IOException e) {
                throw new IllegalStateException(
                        "Could not persist ACK operation", e);
            }

            boolean removed = cell.ack(messageId, ackHash);

            if (!removed) {
                throw new IllegalStateException(
                        "Entry disappeared during ACK");
            }

            sequence++;
            maybeCreateSnapshot();

            return true;
        }
    }

    /**
     * Return the logical partition ID owned by this object.
     */
    public int partitionId() {
        return partition;
    }

    public int getCellCount() {
        return cells.size();
    }

    public long getSequence() {
        synchronized (lock) {
            return sequence;
        }
    }

    /**
     * Map a global cell index to a local Cell.
     */
    private Cell cellAt(int index) throws WrongPartitionException {
        if (index < 0 || Math.floorMod(index, partitions) != partition) {

            throw new WrongPartitionException(index, Math.floorMod(index, partitions), partition);
        }

        int localIndex = Math.floorDiv(index, partitions);

        if (localIndex < 0 || localIndex >= cells.size()) {
            throw new IndexOutOfBoundsException(
                    "Index " + index
                            + " maps to local cell " + localIndex
                            + ", but partition " + partition
                            + " has only " + cells.size() + " cells");
        }

        return cells.get(localIndex);
    }

    /**
     * Apply an operation recovered from the WAL.
     */
    private void applyOperation(Operation operation) throws IOException {
        try {
            Cell cell = cellAt(operation.index());

            switch (operation.type()) {
                case ADD -> cell.add(
                        new Entry(
                                operation.messageId(),
                                operation.value(),
                                operation.tag(),
                                operation.ackHash()
                        )
                );

                case ACK -> cell.ack(
                        operation.messageId(),
                        operation.ackHash()
                );
            }

        } catch (WrongPartitionException e) {
            throw new IOException(
                    "WAL contains an operation for the wrong partition",
                    e
            );
        }
    }

    /**
     * Build a snapshot of this partition only.
     */
    private Snapshot createSnapshot() {
        synchronized (lock) {
            List<Snapshot.SnapshotEntry> entries = new ArrayList<>();

            for (int cellIndex = 0;
                 cellIndex < cells.size();
                 cellIndex++) {

                Cell cell = cells.get(cellIndex);

                for (Entry entry : cell.snapshotEntries()) {
                    int originalIndex =
                            cellIndex * partitions + partition;

                    entries.add(
                            new Snapshot.SnapshotEntry(
                                    originalIndex,
                                    entry.id,
                                    entry.value.clone(),
                                    entry.tag.clone(),
                                    entry.ackHash.clone()
                            )
                    );
                }
            }

            return new Snapshot(sequence, entries);
        }
    }

    /**
     * Restore the contents of a snapshot.
     */
    private void restoreSnapshot(Snapshot snapshot)
            throws IOException {

        for (Snapshot.SnapshotEntry saved : snapshot.entries()) {
            try {
                Cell cell = cellAt(saved.index());

                cell.add(
                        new Entry(
                                saved.messageId(),
                                saved.value().clone(),
                                saved.tag().clone(),
                                saved.ackHash().clone()
                        )
                );

            } catch (WrongPartitionException e) {
                throw new IOException(
                        "Snapshot contains an entry for the wrong partition",
                        e
                );
            }
        }

        sequence = snapshot.sequence();
    }

    /**
     * Create a snapshot when this partition's WAL reaches the threshold.
     */
    private void maybeCreateSnapshot() {
        try {
            if (wal.size() >= SNAPSHOT_THRESHOLD) {
                createAndCompactSnapshot();
            }
        } catch (IOException e) {
            throw new IllegalStateException(
                    "Could not create snapshot", e);
        }
    }

    private void createAndCompactSnapshot() throws IOException {
        synchronized (lock) {
            Snapshot snapshot = createSnapshot();

            snapshotStore.save(snapshot);

            Log.info(
                    "Partition %d: creating snapshot at sequence %d, WAL size %d",
                    partition,
                    snapshot.sequence(),
                    wal.size()
            );

            wal.compact(snapshot.sequence());

            Log.info(
                    "Partition %d: WAL compacted, new size %d",
                    partition,
                    wal.size()
            );
        }
    }

    /*public void applyCommitted(long raftIndex, RaftCommand command) throws WrongPartitionException {
        synchronized (lock) {
            // Already applied before a restart or retry.
            if (raftIndex <= sequence) {
                return;
            }

            // We must apply commands in order.
            if (raftIndex != sequence + 1) {
                throw new IllegalStateException(
                        "Out-of-order committed command: Raft index "
                                + raftIndex + ", expected " + (sequence + 1)
                );
            }

            Cell cell = cellAt(command.index());

            Operation operation = new Operation(
                    command.type(),
                    sequence + 1,
                    command.index(),
                    command.messageId(),
                    command.value(),
                    command.tag(),
                    command.ackHash()
            );

            try {
                // Persist first, then modify the in-memory state.
                wal.append(operation);
            } catch (IOException e) {
                throw new IllegalStateException(
                        "Could not persist committed operation", e
                );
            }

            switch (command.type()) {
                case ADD -> cell.add(new Entry(
                        command.messageId(),
                        command.value(),
                        command.tag(),
                        command.ackHash()
                ));

                case ACK -> {
                    boolean removed = cell.ack(
                            command.messageId(),
                            command.ackHash()
                    );

                    if (!removed) {
                        throw new IllegalStateException(
                                "Committed ACK refers to a missing message"
                        );
                    }
                }
            }

            sequence++;

            maybeCreateSnapshot();
        }
    }*/


    public void applyCommitted(long raftIndex, RaftCommand command)
            throws IOException {

        if (raftIndex < 1) {
            throw new IllegalArgumentException("Invalid Raft index");
        }

        Objects.requireNonNull(command, "command");

        synchronized (lock) {
            Cell cell;

            try {
                cell = cellAt(command.index());
            } catch (WrongPartitionException e) {
                throw new IOException(
                        "Committed command belongs to another partition",
                        e
                );
            }

            long nextSequence = sequence + 1;

            if (command.type() == OperationType.ADD) {

                byte[] value = command.value();
                byte[] tag = command.tag();
                byte[] ackHash = command.ackHash();

                if (value == null || tag == null || ackHash == null
                        || tag.length != 32 || ackHash.length != 32) {
                    throw new IOException("Invalid committed ADD command");
                }

                Operation operation = new Operation(
                        OperationType.ADD,
                        nextSequence,
                        command.index(),
                        command.messageId(),
                        value,
                        tag,
                        ackHash
                );

                // Persist before changing the application state.
                wal.append(operation);

                cell.add(new Entry(
                        command.messageId(),
                        value,
                        tag,
                        ackHash
                ));

            } else if (command.type() == OperationType.ACK) {

                byte[] ackHash = command.ackHash();

                if (ackHash == null || ackHash.length != 32) {
                    throw new IOException("Invalid committed ACK command");
                }

                // A committed ACK must refer to an existing message.
                if (!cell.hasAck(command.messageId(), ackHash)) {
                    throw new IOException(
                            "Committed ACK refers to a missing message"
                    );
                }

                Operation operation = new Operation(
                        OperationType.ACK,
                        nextSequence,
                        command.index(),
                        command.messageId(),
                        null,
                        null,
                        ackHash
                );

                wal.append(operation);

                if (!cell.ack(command.messageId(), ackHash)) {
                    throw new IOException(
                            "Failed to apply committed ACK"
                    );
                }

            } else {
                throw new IOException(
                        "Unsupported command type: " + command.type()
                );
            }

            sequence++;

            maybeCreateSnapshot();
        }
    }


    @Override
    public String toString() {
        synchronized (lock) {
            StringBuilder builder = new StringBuilder();

            builder.append("Partition ").append(partition).append("\n");

            for (int i = 0; i < cells.size(); i++) {
                builder.append(i).append(" : ");
                builder.append(cells.get(i));
                builder.append("\n");
            }

            return builder.toString();
        }
    }

    @Override
    public void close() throws IOException {
        IOException failure = null;
        try {
            wal.close();
        } catch (IOException e) {
            if (failure == null) {
                failure = e;
            } else {
                failure.addSuppressed(e);
            }
        }

        if (failure != null) {
            throw failure;
        }
    }


    private static final class Cell {

        private final List<Entry> entries = new ArrayList<>();

        private synchronized void add(Entry candidate) {
            for (Entry existing : entries) {

                // Do not add the same UUID twice.
                if (existing.id.equals(candidate.id)) {
                    return;
                }

                // Do not add duplicate content.
                if (MessageDigest.isEqual(
                        existing.tag, candidate.tag)
                        && Arrays.equals(
                        existing.value, candidate.value)) {
                    return;
                }
            }

            entries.add(candidate);
        }

        private synchronized Optional<byte[]> take(byte[] wantedTag) {
            Iterator<Entry> iterator = entries.iterator();

            while (iterator.hasNext()) {
                Entry entry = iterator.next();

                if (MessageDigest.isEqual(entry.tag, wantedTag)) {
                    byte[] result = entry.value.clone();
                    iterator.remove();
                    return Optional.of(result);
                }
            }

            return Optional.empty();
        }

        private synchronized Optional<BulletinBoard.PeekedMessage> peek(byte[] tag) {
            Iterator<Entry> iterator = entries.iterator();

            while (iterator.hasNext()) {
                Entry entry = iterator.next();

                if (entry.ackHash != null
                        && MessageDigest.isEqual(entry.tag, tag)) {

                    return Optional.of(new BulletinBoard.PeekedMessage(entry.id, entry.value.clone()));
                }
            }

            return Optional.empty();
        }

        private synchronized boolean ack(
                UUID messageId,
                byte[] ackHash
        ) {
            return entries.removeIf(entry ->
                    messageId.equals(entry.id)
                            && MessageDigest.isEqual(
                            ackHash, entry.ackHash)
            );
        }

        private synchronized boolean hasAck(
                UUID messageId,
                byte[] ackHash
        ) {
            return entries.stream().anyMatch(entry ->
                    messageId.equals(entry.id)
                            && MessageDigest.isEqual(
                            ackHash, entry.ackHash)
            );
        }

        private synchronized List<Entry> snapshotEntries() {
            return new ArrayList<>(entries);
        }

        @Override
        public synchronized String toString() {
            StringBuilder builder = new StringBuilder();

            for (Entry entry : entries) {
                builder.append(entry).append(" ");
            }

            return builder.toString();
        }
    }

    private static final class Entry {

        private final byte[] value;
        private final byte[] tag;
        private final UUID id;
        private final byte[] ackHash;

        private Entry(
                UUID id,
                byte[] value,
                byte[] tag,
                byte[] ackHash
        ) {
            this.id = id;
            this.value = value.clone();
            this.tag = tag.clone();
            this.ackHash = ackHash.clone();
        }

        @Override
        public String toString() {
            StringBuilder builder = new StringBuilder();

            builder.append("[ ")
                    .append(Base64.getEncoder().encodeToString(tag));

            builder.append(" | ")
                    .append(Base64.getEncoder().encodeToString(value));

            builder.append(" | ").append(id);

            builder.append(" | ")
                    .append(Base64.getEncoder().encodeToString(ackHash))
                    .append(" ]");

            return builder.toString();
        }
    }
}
