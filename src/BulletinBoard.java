import java.rmi.Remote;
import java.rmi.RemoteException;
import java.util.Optional;
import java.util.UUID;


public interface BulletinBoard extends Remote {
    int ackSecretLength=32;

    record PeekedMessage(UUID id, byte[] message) { }

    void add(int index, byte[] value, byte[] tag, byte[] ackHash)throws RemoteException;

    /** Geeft het oudste bericht voor het token terug. -> entry wordt niet verwijderd */
    Optional<PeekedMessage> get(int index, byte[] token)throws RemoteException;

    /** Verwijdert het bericht als het ID en het bevestigingsgeheim overeenkomen. */
    boolean ack(int index, UUID messageId, byte[] ackSecret)throws RemoteException;


    int getCellCount() throws RemoteException;
}
