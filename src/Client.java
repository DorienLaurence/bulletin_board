import javax.crypto.*;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;

import org.bouncycastle.crypto.digests.SHA256Digest;
import org.bouncycastle.crypto.generators.HKDFBytesGenerator;
import org.bouncycastle.crypto.params.HKDFParameters;
import org.bouncycastle.jce.spec.ElGamalParameterSpec;


public class Client {
    private String name;
    private InMemoryBulletinBoard board;
    private SecretKey secretKeySend;
    private int indexSend;
    private byte[] tokenSend;

    private SecretKey secretKeyReceive;
    private int indexReceive;
    private byte[] tokenReceive;

    private final int tokenLength= 32;
    private final int saltLength=32;
    private final int idxLength=Integer.BYTES;
    private final int ivLength=12;
    private final int tagLength=128;
    private static final String ALGORITHM= "AES/GCM/NoPadding";

    public Client(String name,InMemoryBulletinBoard board, ChannelState sendState, ChannelState receiveState) {
        this.name = name;
        this.board = board;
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


    public void send(String message) throws NoSuchPaddingException, NoSuchAlgorithmException, InvalidKeyException, IllegalBlockSizeException, BadPaddingException, InvalidAlgorithmParameterException {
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

    public void receive() throws NoSuchPaddingException, NoSuchAlgorithmException, InvalidKeyException, IllegalBlockSizeException, BadPaddingException, InvalidAlgorithmParameterException {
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
}

class KeyDerivation {
    private static final SecureRandom RANDOM = new SecureRandom();

    public static SecretKey deriveKey(SecretKey previousKey, byte[] salt) {
        byte[] ikm = previousKey.getEncoded();

        // Info mag vaste waarde blijven, ook voor alle clients hetzelfde
        // dient enkel als context separation, om verschillende applicaties te scheiden (hier maar 1 appl. dus zelfde)
        byte[] info = "bulletin-board-next-message".getBytes();

        HKDFBytesGenerator hkdf = new HKDFBytesGenerator(new SHA256Digest());
        hkdf.init(new HKDFParameters(ikm, salt, info));

        byte[] newKey = new byte[32];
        hkdf.generateBytes(newKey, 0, newKey.length);

        return new SecretKeySpec(newKey, "AES");
    }
}
