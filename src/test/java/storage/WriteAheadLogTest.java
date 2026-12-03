package test.java.storage;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import storage.Operation;
import storage.OperationType;
import storage.WriteAheadLog;

import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.List;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.*;

class WriteAheadLogTest {

    @TempDir
    Path tempDir;

    private WriteAheadLog createWal() throws Exception {
        return new WriteAheadLog(tempDir.resolve("test.wal"));
    }

    private Operation operation(long sequence) {
        // Adapt this constructor to your actual Operation record.
        return new Operation(
                OperationType.ADD,
                sequence,
                0,
                UUID.randomUUID(),
                new byte[]{1, 2, 3},
                new byte[]{4, 5},
                new byte[]{6, 7}
        );
    }

    @Test
    void recoverWithoutSnapshot() throws Exception {
        try (WriteAheadLog wal = createWal()) {
            wal.append(operation(1));
            wal.append(operation(2));
            wal.append(operation(3));

            List<Operation> recovered = wal.recover(0);

            assertEquals(
                    List.of(1L, 2L, 3L),
                    recovered.stream().map(Operation::sequence).toList()
            );
        }
    }

    @Test
    void recoverUncompactedWalWithSnapshot() throws Exception {
        try (WriteAheadLog wal = createWal()) {
            for (int i = 1; i <= 5; i++) {
                wal.append(operation(i));
            }

            List<Operation> recovered = wal.recover(3);

            assertEquals(
                    List.of(4L, 5L),
                    recovered.stream().map(Operation::sequence).toList()
            );
        }
    }

    @Test
    void recoverCompactedWalWithSnapshot() throws Exception {
        try (WriteAheadLog wal = createWal()) {
            for (int i = 1; i <= 5; i++) {
                wal.append(operation(i));
            }

            wal.compact(3);

            List<Operation> recovered = wal.recover(3);

            assertEquals(
                    List.of(4L, 5L),
                    recovered.stream().map(Operation::sequence).toList()
            );
        }
    }

    @Test
    void recoverEmptyWalWithSnapshot() throws Exception {
        try (WriteAheadLog wal = createWal()) {
            List<Operation> recovered = wal.recover(5);

            assertTrue(recovered.isEmpty());
        }
    }

    @Test
    void recoverTruncatesIncompleteTrailingRecord() throws Exception {
        Path path = tempDir.resolve("incomplete.wal");

        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            wal.append(operation(1));
            wal.append(operation(2));
            wal.append(operation(3));
        }

        // Remove the last 5 bytes of the WAL.
        long originalSize = Files.size(path);
        try (FileChannel channel = FileChannel.open(path, StandardOpenOption.WRITE)) {
            channel.truncate(originalSize - 5);
        }

        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            List<Operation> recovered = wal.recover(0);

            assertEquals(2, recovered.size());
            assertEquals(1, recovered.get(0).sequence());
            assertEquals(2, recovered.get(1).sequence());

            // The incomplete record should have been removed.
            assertTrue(Files.size(path) < originalSize);
        }
    }

    @Test
    void recoverSkipsOperationsAlreadyInSnapshot() throws Exception {
        Path path = tempDir.resolve("snapshot-uncompacted.wal");

        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            wal.append(operation(1));
            wal.append(operation(2));
            wal.append(operation(3));
            wal.append(operation(4));
            wal.append(operation(5));
        }

        try (WriteAheadLog wal = new WriteAheadLog(path)) {
            List<Operation> recovered = wal.recover(3);

            assertEquals(2, recovered.size());
            assertEquals(4, recovered.get(0).sequence());
            assertEquals(5, recovered.get(1).sequence());
        }
    }

    @Test
    void recoverAfterSnapshotBeforeCompaction() throws Exception {
        Path walPath = tempDir.resolve("crash-before-compaction.wal");

        // First server session: write operations and save snapshot.
        try (WriteAheadLog wal = new WriteAheadLog(walPath)) {
            wal.append(operation(1));
            wal.append(operation(2));
            wal.append(operation(3));

            // Simulate a snapshot containing state through sequence 3.
            // No WAL compaction is performed.
        }

        // Simulate restart with snapshot sequence 3.
        try (WriteAheadLog wal = new WriteAheadLog(walPath)) {
            List<Operation> recovered = wal.recover(3);

            assertTrue(recovered.isEmpty());
        }
    }

    @Test
    void recoverAfterSnapshotAndCompaction() throws Exception {
        Path walPath = tempDir.resolve("crash-after-compaction.wal");

        // First server session.
        try (WriteAheadLog wal = new WriteAheadLog(walPath)) {
            wal.append(operation(1));
            wal.append(operation(2));
            wal.append(operation(3));
            wal.append(operation(4));
            wal.append(operation(5));

            // Snapshot represents state through sequence 3.
            wal.compact(3);
        }

        // Simulate restart with snapshot sequence 3.
        try (WriteAheadLog wal = new WriteAheadLog(walPath)) {
            List<Operation> recovered = wal.recover(3);

            assertEquals(2, recovered.size());
            assertEquals(4, recovered.get(0).sequence());
            assertEquals(5, recovered.get(1).sequence());
        }
    }
}