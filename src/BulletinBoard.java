import java.util.Optional;
import java.util.UUID;


public interface BulletinBoard {
    int ackSecretLength=32;

    record PeekedMessage(UUID id, byte[] message) { }

    void add(int index, byte[] value, byte[] tag, byte[] ackHash);

    Optional<PeekedMessage> get(int index, byte[] token);

    boolean ack(int index, UUID messageId, byte[] ackSecret);


}
