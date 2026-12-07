package storage;

import java.util.List;
import java.util.Map;
import java.util.UUID;

public record Snapshot(long sequence, List<SnapshotEntry> entries, Map<String, AddReceipt> acceptedAdds, Map<UUID, AckReceipt> acceptedAcks) {

    public Snapshot {
        if (sequence < 0) {
            throw new IllegalArgumentException("Invalid snapshot sequence");
        }

        entries = List.copyOf(entries);
        acceptedAdds = Map.copyOf(acceptedAdds);
        acceptedAcks = Map.copyOf(acceptedAcks);
    }

    public record SnapshotEntry(int index, UUID messageId, byte[] value, byte[] tag, byte[] ackHash) {
        public SnapshotEntry {
            if (index < 0 || messageId == null || value == null || tag == null || ackHash == null) {
                throw new IllegalArgumentException("Invalid SnapshotEntry");
            }

            value = value.clone();
            tag = tag.clone();
            ackHash = ackHash.clone();
        }

        @Override
        public byte[] value() {
            return value.clone();
        }

        @Override
        public byte[] tag() {
            return tag.clone();
        }

        @Override
        public byte[] ackHash() {
            return ackHash.clone();
        }
    }
}
