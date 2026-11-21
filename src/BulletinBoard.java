import java.util.Optional;
import java.util.UUID;


public interface BulletinBoard {
    int ackSecretLength=32;

    record PeekedMessage(UUID id, byte[] message) { }

    void add(int index, byte[] value, byte[] tag, byte[] ackHash);

    /** Geeft het oudste bericht voor het token terug. -> entry wordt niet verwijderd */
    Optional<PeekedMessage> get(int index, byte[] token);

    /** Verwijdert het bericht als het ID en het bevestigingsgeheim overeenkomen. */
    boolean ack(int index, UUID messageId, byte[] ackSecret);


}
