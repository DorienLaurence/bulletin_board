package storage;

import java.util.List;
import java.util.UUID;

public record Snapshot(long sequence, List<SnapshotEntry> entries) {

    public Snapshot {
        if (sequence < 0) {
            throw new IllegalArgumentException("Invalid snapshot sequence");
        }

        entries = List.copyOf(entries);
    }

    public record SnapshotEntry(int index, UUID messageId, byte[] value, byte[] tag, byte[] ackHash) {}
}
