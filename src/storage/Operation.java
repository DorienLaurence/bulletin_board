package storage;

import java.util.UUID;

public record Operation(
        OperationType type,
        long sequence,
        int index,
        UUID messageId,
        byte[] value,
        byte[] tag,
        byte[] ackHash
) {}

