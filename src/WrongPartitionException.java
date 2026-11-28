public class WrongPartitionException extends Exception {
    public WrongPartitionException(String message) {
        super(message);
    }

    public WrongPartitionException(int cell, int owner, int self) {
        super("cell " + cell + " belongs to partition " + owner + ", not to partition " + self);
    }
}
