package storage;

public record AckReceipt(int index, byte[] hash) {
    public AckReceipt {
        if (index < 0 || hash == null || hash.length != 32) {
            throw new IllegalArgumentException("Invalid AckReceipt");
        }
        hash = hash.clone();
    }

    @Override
    public byte[] hash() {
        return hash.clone();
    }
}
