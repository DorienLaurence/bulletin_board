import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.UnicastRemoteObject;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

public class BBServer extends UnicastRemoteObject implements BulletinBoard {

    static final String BINDING= "BulletinBoardService";
    private static Registry registry;
    private static BBServer instance;

    private final int partition;
    private final int partitions;

    private final List<BBServer.Cell> cells;
    private final AtomicLong requests = new AtomicLong(); //TODO: voor in toekomst, load balancing



    //OPMERKING: cellCount per server
    private BBServer(int cellCount, int partition, int partitions) throws RemoteException {
        this.partition = partition;
        this.partitions = partitions;
        if (cellCount <= 0) {
            throw new IllegalArgumentException("Het aantal cellen moet positief zijn");
        }
        List<BBServer.Cell> allocated = new ArrayList<>(cellCount);
        for (int i = 0; i < cellCount; i++) {
            allocated.add(new BBServer.Cell());
        }
        cells = List.copyOf(allocated);

    }

    @Override
    public  void add(int index, byte[] value, byte[] tag, byte[] ackHash) {
        Objects.requireNonNull(value, "value mag niet null zijn");
        Objects.requireNonNull(tag, "tag mag niet null zijn");
        Objects.requireNonNull(ackHash, "ackHash mag niet null zijn");

        if (tag.length != Tags.LENGTH_BYTES || ackHash.length != Tags.LENGTH_BYTES) {
            throw new IllegalArgumentException("Een SHA-256-tag/bevestiging moet 32 bytes bevatten");
        }
        // Kopieer arrays: de aanroeper mag opgeslagen gegevens niet achteraf wijzigen.
        cellAt(index).add(new BBServer.Entry(value.clone(), tag.clone() ,ackHash.clone()));
        requests.incrementAndGet();
    }



    @Override
    public PeekedMessage get(int index, byte[] token) {
        byte[] wantedTag = Tags.fromToken(token);
        requests.incrementAndGet();
        return cellAt(index).peek(wantedTag).orElse(null);
    }

    @Override
    public boolean ack(int index, UUID messageId, byte[] ackSecret) {
        Objects.requireNonNull(messageId, "messageId mag niet null zijn");
        Objects.requireNonNull(ackSecret, "ackSecret mag niet null zijn");
        if (ackSecret.length != ackSecretLength) {
            throw new IllegalArgumentException("Een bevestigingsgeheim moet 32 bytes bevatten");
        }
        return cellAt(index).ack(messageId, Tags.fromToken(ackSecret));
    }

    @Override
    public int partition() {
        return partition;
    }

    private void checkOwner(int cell) throws WrongPartitionException {
        int owner = Math.floorMod(cell, partitions); // FIXME: cell // partitions geeft de juiste partition, niet de floorMod
        if (owner != partition) {
            throw new WrongPartitionException(cell, owner, partition);
        }
    }

    private BBServer.Cell cellAt(int index) {
        if (index < 0 || Math.floorMod(index, partitions) != partition) {
            throw new IllegalArgumentException("Verkeerde partitie voor index " + index);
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


    static void run() throws Exception {
        //int partition= Integer.parseInt(System.getenv("PARTITION"));
        int partition = Integer.parseInt(Config.require("PARTITION"));
        int partitions = Config.envInt("PARTITIONS", 3);
        int registryPort = Config.envInt("REGISTRY_PORT", 1099);
        if (partition < 0 || partition >= partitions) {
            throw new IllegalArgumentException("PARTITION must be in [0, " + partitions + ")");
        }

        instance = new BBServer(Config.envInt("CELLCOUNT", 20),partition, partitions);
        registry = LocateRegistry.createRegistry(registryPort);

        int stubPort= Config.envInt("EXPORT_PORT", 0);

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
            //checken op dubbele entries met zelfde inhoud; als dubbele gevonden -> return
            for (BBServer.Entry existing : entries) {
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


        private Entry(byte[] value, byte[] tag, byte[] ackHash) {
            this.value = value;
            this.tag = tag;
            this.id = UUID.randomUUID();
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
