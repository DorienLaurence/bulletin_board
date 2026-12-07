import storage.*;

import java.io.IOException;
import java.nio.file.Path;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

public class BBServer implements BulletinBoard {

    static final String BINDING= "BulletinBoardService";
    private static Registry registry;
    private static BBServer instance;

    private final int partition;
    private final int partitions;

    private final List<BBServer.Cell> cells;
    private final AtomicLong requests = new AtomicLong(); //TODO: voor in toekomst, load balancing

    private final WriteAheadLog wal;
    private long sequence;
    private final Object lock = new Object();

    private static final long SNAPSHOT_THRESHOLD = Config.envLong("SNAPSHOT_THRESHOLD", 64L * 1024 * 1024); // neem snapshot als wal > 64 MB
    private final SnapshotStore snapshotStore;

    public record AddReceipt(int index, byte[] fingerprint) { }
    public record AckReceipt(int index, byte[] hash) { }

    private final Map<String, AddReceipt> acceptedAdds = new HashMap<>(); //ackHash + (index, encrypted message, tag)
    private final Map<UUID, AckReceipt> acceptedAcks = new HashMap<>(); //messageID + (index, ackHash)


    //OPMERKING: cellCount per server
    private BBServer(int cellCount, int partition, int partitions, int stubport) throws RemoteException, IOException {
        this.partition = partition;
        this.partitions = partitions;
        if (cellCount <= 0) {
            throw new IllegalArgumentException("The number of cells must be positive");
        }
        List<BBServer.Cell> allocated = new ArrayList<>(cellCount);
        for (int i = 0; i < cellCount; i++) {
            allocated.add(new BBServer.Cell());
        }
        cells = List.copyOf(allocated);

        Path logPath = Path.of(Config.env("DATA_DIR", "/app/data"), "partition-" + partition + ".wal");
        wal = new WriteAheadLog(logPath);

        snapshotStore = new SnapshotStore(Path.of(Config.env("DATA_DIR", "/app/data"), "partition-" + partition + ".snapshot"));
        Snapshot snapshot = snapshotStore.load();

        if (snapshot != null) {
            restoreSnapshot(snapshot);
        }

        List<Operation> recovered = wal.recover(sequence);

        for (Operation op : recovered) {
            applyOperation(op);
            sequence = op.sequence();
        }

    }

    //byte[] omzetten naar een String om te zoeken in map
    private static String addKey(byte[] ackHash) {
        return Base64.getEncoder().encodeToString(ackHash);
    }

    private static byte[] fingerprint(byte[] tag, byte[] value) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            digest.update(tag);
            return digest.digest(value);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is unavailable in this Java runtime", e);
        }
    }

    @Override
    public  void add(int index, byte[] value, byte[] tag, byte[] ackHash) throws WrongPartitionException {
        Objects.requireNonNull(value, "value must not be null");
        Objects.requireNonNull(tag, "tag must not be null");
        Objects.requireNonNull(ackHash, "ackHash must not be null");

        synchronized (lock) {
            Cell cell = cellAt(index);

            String key = addKey(ackHash);
            byte[] fingerprint = fingerprint(tag, value);
            //Check of voor die ackHash er nog messages aanwezig zijn en die overeenkomt met de fingerprint/message .
            AddReceipt existing = acceptedAdds.get(key);
            if (existing != null) {
                if (existing.index() != index
                        || !MessageDigest.isEqual(existing.fingerprint(), fingerprint)) {
                    throw new IllegalArgumentException(
                            "The acknowledgment hash is already associated with another message");
                }
                return;
            }

            UUID id = UUID.randomUUID();
            Operation operation = new Operation(
                    OperationType.ADD, sequence+1, index, id, value.clone(), tag.clone(), ackHash.clone()
            );

            if (tag.length != Tags.LENGTH_BYTES || ackHash.length != Tags.LENGTH_BYTES) {
                throw new IllegalArgumentException("The tag and acknowledgment hash must each be 32 bytes");
            }

            try {
                wal.append(operation);
            } catch (IOException e) {
                throw new IllegalStateException("Could not persist ADD operation", e);
            }

            // Kopieer arrays: de aanroeper mag opgeslagen gegevens niet achteraf wijzigen.
            System.out.println("Plaats message op: "+ index);
            cell.add(new Entry(id, value.clone(), tag.clone(), ackHash.clone()));
            acceptedAdds.put(key, new AddReceipt(index, fingerprint));
            sequence++;
            requests.incrementAndGet();

            maybeCreateSnapshot();
        }


    }



    @Override
    public PeekedMessage get(int index, byte[] token) throws WrongPartitionException {
        System.out.println("Haal message op: "+ index);
        byte[] wantedTag = Tags.fromToken(token);
        requests.incrementAndGet();
        return cellAt(index).peek(wantedTag).orElse(null);
    }

    @Override
    public boolean ack(int index, UUID messageId, byte[] ackSecret) throws WrongPartitionException {
        Objects.requireNonNull(messageId, "messageId must not be null");
        Objects.requireNonNull(ackSecret, "ackSecret must not be null");
        if (ackSecret.length != ackSecretLength) {
            throw new IllegalArgumentException("The acknowledgment secret must be 32 bytes");
        }

        synchronized (lock) {
            Cell cell = cellAt(index);
            byte[] ackHash = Tags.fromToken(ackSecret);

            AckReceipt previous = acceptedAcks.get(messageId);
            if (previous != null) {
                return previous.index() == index
                        && MessageDigest.isEqual(previous.hash(), ackHash);
            }

            // schrijf geen ACK naar de wal als de message niet bestaat
            if (!cell.hasAck(messageId, ackHash)) {
                return false;
            }

            Operation operation = new Operation(OperationType.ACK, sequence+1, index, messageId, null, null, ackHash.clone());

            try {
                wal.append(operation);
            } catch (IOException e) {
                throw new IllegalStateException("Could not persist ACK operation", e);
            }

            boolean removed = cell.ack(messageId, ackHash);

            if (!removed) {
                throw new IllegalStateException("Entry disappeared during ACK");
            }
            sequence++;
            acceptedAcks.put(messageId, new AckReceipt(index, ackHash));

            maybeCreateSnapshot();
            return true;
        }
    }

    @Override
    public int partition() {
        return partition;
    }

    private BBServer.Cell cellAt(int index) throws WrongPartitionException {
        if (index < 0 || Math.floorMod(index, partitions) != partition) {
            throw new WrongPartitionException(index, Math.floorMod(index, partitions), partition);
        }
        return cells.get(Math.floorDiv(index,partitions));
    }

    public int getCellCount() {
        return cells.size();
    }

    @Override
    public synchronized String toString() {
        StringBuilder builder = new StringBuilder();
        int count=0;
        for(BBServer.Cell cell : cells) {
            builder.append(count+" : ");
            builder.append(cell.toString());
            builder.append("\n");
            count++;
        }
        return builder.toString();
    }

    private void applyOperation(Operation op) throws IOException {
        try {
            Cell cell = cellAt(op.index());
            switch (op.type()) {
                case ADD -> {
                    cell.add(new Entry(op.messageId(), op.value(), op.tag(), op.ackHash()));
                    acceptedAdds.putIfAbsent(addKey(op.ackHash()), new AddReceipt(op.index(), fingerprint(op.tag(), op.value())));
                }
                case ACK -> {
                    cell.ack(op.messageId(), op.ackHash());
                    acceptedAcks.put(op.messageId(), new AckReceipt(op.index(), op.ackHash()));
                }
            }
        } catch (WrongPartitionException e) {
            throw new IOException("WAL contains an operation for the wrong partition");
        }
    }

    private Snapshot createSnapshot() {
        synchronized (lock) {
            List<Snapshot.SnapshotEntry> entries = new ArrayList<>();

            for (int cellIndex = 0; cellIndex < cells.size(); cellIndex++) {
                Cell cell = cells.get(cellIndex);

                for (Entry entry : cell.snapshotEntries()) {
                    int originalIndex = cellIndex * partitions + partition;

                    entries.add(new Snapshot.SnapshotEntry(originalIndex, entry.id, entry.value.clone(), entry.tag.clone(), entry.ackHash.clone()));
                }
            }

            return new Snapshot(sequence, entries, new HashMap<>(acceptedAdds), new HashMap<>(acceptedAcks));
        }
    }

    private void restoreSnapshot(Snapshot snapshot) throws IOException {
        for (Snapshot.SnapshotEntry saved : snapshot.entries()) {
            try {
                Cell cell = cellAt(saved.index());

                cell.add(new Entry(saved.messageId(), saved.value().clone(), saved.tag().clone(), saved.ackHash().clone()));
            } catch (WrongPartitionException e) {
                throw new IOException("Snapshot contains an entry for the wrong partition", e);
            }
        }

        acceptedAdds.putAll(snapshot.acceptedAdds());
        acceptedAcks.putAll(snapshot.acceptedAcks());

        sequence = snapshot.sequence();
    }

    private void maybeCreateSnapshot() {
        try {
            if (wal.size() >= SNAPSHOT_THRESHOLD) {
                createAndCompactSnapshot();
            }
        } catch (IOException e) {
            throw new IllegalStateException("Could not create snapshot", e);
        }
    }

    private void createAndCompactSnapshot() throws IOException {
        synchronized (lock) {
            Snapshot snapshot = createSnapshot();
            snapshotStore.save(snapshot);
            Log.info("Creating snapshot at sequence %d, WAL size %d", snapshot.sequence(), wal.size());
            wal.compact(snapshot.sequence());
            Log.info("WAL compacted, new size %d", wal.size());
        }
    }


    static void run() throws Exception {
        //int partition= Integer.parseInt(System.getenv("PARTITION"));
        int partition = Integer.parseInt(Config.require("PARTITION"));
        int partitions = Config.envInt("PARTITIONS", 3);
        int registryPort = Config.envInt("REGISTRY_PORT", 1099);
        if (partition < 0 || partition >= partitions) {
            throw new IllegalArgumentException("PARTITION must be in [0, " + partitions + ")");
        }
        int stubPort= Config.envInt("EXPORT_PORT", 0);
        instance = new BBServer(Config.envInt("CELLCOUNT", 20),partition, partitions, stubPort);
        registry = LocateRegistry.createRegistry(registryPort);

        BulletinBoard stub = (BulletinBoard) UnicastRemoteObject.exportObject(instance, stubPort);
        registry.rebind(BINDING, stub);

        Log.info("partition %d/%d ready, registry port %d", partition, partitions, registryPort);
        Log.info("stub handed to clients: %s", stub);

        while (true) {
            Thread.sleep(10_000);
            Log.info("partition %d: %d requests served", partition, instance.requests.get());
        }
    }



    private static final class Cell {
        private final List<BBServer.Entry> entries = new ArrayList<>();

        private synchronized void add(BBServer.Entry candidate) {
            for (BBServer.Entry existing : entries) {
                // als dezelfde UUID -> operatie geen twee keer doen dus return
                if (existing.id.equals(candidate.id)) {
                    return;
                }
                //checken op dubbele entries met zelfde inhoud; als dubbele gevonden -> return
                if (MessageDigest.isEqual(existing.tag, candidate.tag)
                        && Arrays.equals(existing.value, candidate.value)) {
                    return;
                }
            }
            entries.add(candidate);
        }

        //neem bericht met bep. tag uit cell -> verwijdert
        private synchronized Optional<byte[]> take(byte[] wantedTag) {
            Iterator<BBServer.Entry> iterator = entries.iterator();

            //overlopen v. alle entries -> tag gelijk -> verwijder
            while (iterator.hasNext()) {
                BBServer.Entry entry = iterator.next();

                //OPM: (t1, v1) (t1, v2) -> pak oudste, eerste
                if (MessageDigest.isEqual(entry.tag, wantedTag)) {
                    byte[] result = entry.value.clone();
                    iterator.remove();
                    return Optional.of(result);
                }
            }
            return Optional.empty();
        }

        //retourneert encr. M. + UUID
        private synchronized Optional<PeekedMessage> peek(byte[] tag){
            Iterator<BBServer.Entry> iterator = entries.iterator();

            //overlopen van alle entries -> tag gelijk en ackHash!=null -> retourneer
            while(iterator.hasNext()){
                BBServer.Entry entry = iterator.next();

                if(entry.ackHash !=null  &&MessageDigest.isEqual(entry.tag, tag)){
                    PeekedMessage pkMessage= new PeekedMessage(entry.id, entry.value.clone());
                    return Optional.of(pkMessage);
                }
            }
            return Optional.empty();
        }

        private synchronized boolean ack(UUID messageID, byte[] ackHash){
            return entries.removeIf(entry -> messageID.equals(entry.id)
                    && MessageDigest.isEqual(ackHash, entry.ackHash));
        }

        private synchronized boolean hasAck(UUID messageID, byte[] ackHash){
            return entries.stream().anyMatch(entry -> messageID.equals(entry.id)
                    && MessageDigest.isEqual(ackHash, entry.ackHash));
        }

        private synchronized List<BBServer.Entry> snapshotEntries() {
            return new ArrayList<>(entries);
        }

        @Override
        public String toString() {
            StringBuilder builder = new StringBuilder();
            for (BBServer.Entry entry : entries) {
                builder.append(entry.toString());
                builder.append(" ");
            }
            return builder.toString();
        }
    }

    private static final class Entry {
        private final byte[] value;
        private final byte[] tag;
        private final UUID id;
        private final byte[] ackHash;


        private Entry(UUID id, byte[] value, byte[] tag, byte[] ackHash) {
            this.value = value;
            this.tag = tag;
            this.id = id;
            this.ackHash = ackHash;
        }

        @Override
        public String toString() {
            StringBuilder builder = new StringBuilder();
            builder.append("[ " + Base64.getEncoder().encodeToString(tag));
            builder.append(" | " + Base64.getEncoder().encodeToString(value));
            builder.append(" | " + id);
            builder.append(" | " + Base64.getEncoder().encodeToString(ackHash)+" ]");
            return builder.toString();
        }
    }
}
