import java.security.MessageDigest;
import java.util.*;

/**
 * Bord in RAM. Geen netwerk, sleutels, encryptie, schijfopslag of capaciteitslimiet.
 * Elke cel bewaart een verzameling (value, tag)-paren in invoegvolgorde.
 */
public final class InMemoryBulletinBoard implements BulletinBoard {
    private final List<Cell> cells;

    private static final class Cell {
        private final List<Entry> entries = new ArrayList<>();

        private synchronized void add(Entry candidate) {
            //checken op dubbele entries met zelfde inhoud; als dubbele gevonden -> return
            for (Entry existing : entries) {
                if (MessageDigest.isEqual(existing.tag, candidate.tag)
                        && Arrays.equals(existing.value, candidate.value)) {
                    return;
                }
            }
            entries.add(candidate);
        }

        //neem bericht met bep. tag uit cell -> verwijdert
        private synchronized Optional<byte[]> take(byte[] wantedTag) {
            Iterator<Entry> iterator = entries.iterator();

            //overlopen v. alle entries -> tag gelijk -> verwijder
            while (iterator.hasNext()) {
                Entry entry = iterator.next();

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
            Iterator<Entry> iterator = entries.iterator();

            //overlopen van alle entries -> tag gelijk en ackHash!=null -> retourneer
            while(iterator.hasNext()){
                Entry entry = iterator.next();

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
            for (Entry entry : entries) {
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

    public InMemoryBulletinBoard(int cellCount) {
        if (cellCount <= 0) {
            throw new IllegalArgumentException("Het aantal cellen moet positief zijn");
        }
        List<Cell> allocated = new ArrayList<>(cellCount);
        for (int i = 0; i < cellCount; i++) {
            allocated.add(new Cell());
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
        cellAt(index).add(new Entry(value.clone(), tag.clone() ,ackHash.clone()));
    }

    @Override
    public Optional<PeekedMessage> get(int index, byte[] token) {
        byte[] wantedTag = Tags.fromToken(token);
        return cellAt(index).peek(wantedTag);
    }

    public boolean ack(int index, UUID messageId, byte[] ackSecret) {
        Objects.requireNonNull(messageId, "messageId mag niet null zijn");
        Objects.requireNonNull(ackSecret, "ackSecret mag niet null zijn");
        if (ackSecret.length != ackSecretLength) {
            throw new IllegalArgumentException("Een bevestigingsgeheim moet 32 bytes bevatten");
        }
        return cellAt(index).ack(messageId, Tags.fromToken(ackSecret));
    }

    private Cell cellAt(int index) {
        return cells.get(Math.floorMod(index, cells.size()));
    }

    public int getCellCount() {
        return cells.size();
    }

    @Override
    public synchronized String toString() {
        StringBuilder builder = new StringBuilder();
        int count=0;
        for(Cell cell : cells) {
            builder.append(count+" : ");
            builder.append(cell.toString());
            builder.append("\n");
            count++;
        }
        return builder.toString();
    }
}
