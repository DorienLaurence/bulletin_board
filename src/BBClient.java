import javax.crypto.BadPaddingException;
import javax.crypto.IllegalBlockSizeException;
import javax.crypto.NoSuchPaddingException;
import javax.crypto.SecretKey;
import java.rmi.NotBoundException;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.security.InvalidAlgorithmParameterException;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Optional;
import java.util.UUID;

public class BBClient {

    private String name;
    private static BulletinBoard board;

    private SecretKey secretKeySend;
    private int indexSend;
    private byte[] tokenSend;

    private SecretKey secretKeyReceive;
    private int indexReceive;
    private byte[] tokenReceive;

    private final int tokenLength= 32;
    private final int saltLength=32;

    public BBClient(String name, ChannelState sendState, ChannelState receiveState) {
        this.name = name;
        secretKeySend= sendState.key();
        indexSend= sendState.index();
        tokenSend= sendState.token();
        secretKeyReceive= receiveState.key();
        indexReceive= receiveState.index();
        tokenReceive= receiveState.token();

    }

    private void write(String message){
        System.out.println(name+ ": "+ message);
    }

    public void send(String message) throws NoSuchPaddingException, NoSuchAlgorithmException, InvalidKeyException, IllegalBlockSizeException, BadPaddingException, InvalidAlgorithmParameterException, RemoteException {
        SecureRandom random = new SecureRandom();

        // genereer random volgende index
        int nextIdx = random.nextInt(board.getCellCount());
        // genereer random volgende token
        byte[] nextToken = new byte[tokenLength];
        random.nextBytes(nextToken);
        // genereer een salt voor de volgende key
        byte[] salt = new byte[saltLength];
        random.nextBytes(salt);
        //genereer een bevestiging
        byte[] ackSecret= new byte[BulletinBoard.ackSecretLength];
        random.nextBytes(ackSecret);


        // combineer message, nextIdx, nextToken en bevestiging(en salt voor KDF)
        MessagePacket messagePacket= new MessagePacket(message, nextIdx, nextToken, ackSecret, salt);
        byte[] combined= messagePacket.encode();

        //encrypteer
        byte[] encrypted =MessageCipher.encrypt(secretKeySend,combined, random);

        //plaats op board en hash token & bevestiging
        board.add(indexSend, encrypted, Tags.fromToken(tokenSend), Tags.fromToken(ackSecret));

        // overschrijf huidige index en token met volgende
        indexSend = nextIdx;
        tokenSend = nextToken;

        // genereer nieuwe symmetrische key
        secretKeySend = KeyDerivation.deriveKey(secretKeySend, salt);
        write(message);

    }

    public void receive() throws NoSuchPaddingException, NoSuchAlgorithmException, InvalidKeyException, IllegalBlockSizeException, BadPaddingException, InvalidAlgorithmParameterException, RemoteException {
        Optional<BulletinBoard.PeekedMessage> optionalU = board.get(indexReceive, tokenReceive);

        if (optionalU.isEmpty()) {
            return;
        }

        BulletinBoard.PeekedMessage pkdMessage = optionalU.get();
        UUID messageId= pkdMessage.id();
        byte[] u = pkdMessage.message();

        // decrypt
        // u bestaat uit 4 delen:
        // 1: message (variabele lengte)
        // 2: nextIndex (Integer.BYTES lengte)
        // 3: nextToken (32 bytes)
        // 4: salt (32 bytes)

        byte[] combinedPlaintext =MessageCipher.decrypt(secretKeyReceive, u);
        MessagePacket messagePacket= MessagePacket.decode(combinedPlaintext);
        String message= messagePacket.message();
        int nextIdx= messagePacket.nextIndex();
        byte[] nextToken= messagePacket.nextToken();


        //check of ackSecret overeenkomt met de hash in entry -> JA: verwijderen
        if(!board.ack(indexReceive,messageId, messagePacket.ackSecret())){
            return;
        }

        System.out.println(message);
        indexReceive = nextIdx;
        tokenReceive = nextToken;

        secretKeyReceive = KeyDerivation.deriveKey(secretKeyReceive, messagePacket.salt());


    }


    static void run() throws Exception{

        try {
            // TODO: aanpassen naar een ServerHandle als we met partitions werken

            Registry registry = LocateRegistry.getRegistry("localhost", 1099);
            board = (BulletinBoard) registry.lookup("BulletinBoardService");

            // TODO: client attributes configureren via environment vairables
            // Config.env()...
            // ipv hard coded

            String name = "Client1";
            ChannelState c1ToCx= new ChannelState(board.getCellCount());
            ChannelState cxToC1= new ChannelState(board.getCellCount());


            BBClient client = new BBClient(name, c1ToCx, cxToC1);

            client.test();
        } catch (Exception e) {
            System.out.println(e);
        }


    }


    // TODO: maak auto(), manual()... clients
    // Test client door een send (geen receive want test voor slechts 1 client)
    // NOG GEEN INTERACTIE TUSSEN CLIENTS MOGELIJK!!
    private void test() throws InvalidAlgorithmParameterException, NoSuchPaddingException, IllegalBlockSizeException, NoSuchAlgorithmException, BadPaddingException, InvalidKeyException, RemoteException {
        send("messageTest");
    }
}


