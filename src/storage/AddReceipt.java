package storage;

public record AddReceipt(int index, byte[] fingerprint) {
    public AddReceipt {
        if (index < 0 || fingerprint == null || fingerprint.length != 32) {
            throw new IllegalArgumentException("Invalid AddReceipt");
        }
        fingerprint = fingerprint.clone();
    }

    @Override
    public byte[] fingerprint() {
        return fingerprint.clone();
    }
}


