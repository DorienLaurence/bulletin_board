import java.io.Serializable;
import java.rmi.Remote;
import java.rmi.RemoteException;
import java.util.Optional;
import java.util.UUID;


public interface BulletinBoard extends Remote {
    int ackSecretLength=32;
//    int cellCount;

    record PeekedMessage(UUID id, byte[] message) implements Serializable { }

    void add(int index, byte[] value, byte[] tag, byte[] ackHash)throws RemoteException, WrongPartitionException;

    /** Geeft het oudste bericht voor het token terug of null. -> entry wordt niet verwijderd */
    PeekedMessage get(int index, byte[] token)throws RemoteException, WrongPartitionException;

    /** Verwijdert het bericht als het ID en het bevestigingsgeheim overeenkomen. */
    boolean ack(int index, UUID messageId, byte[] ackSecret) throws RemoteException, WrongPartitionException;


    int getCellCount() throws RemoteException;

    int partition() throws RemoteException;
}
