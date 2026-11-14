import javax.crypto.*;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

import org.bouncycastle.crypto.digests.SHA256Digest;
import org.bouncycastle.crypto.generators.HKDFBytesGenerator;
import org.bouncycastle.crypto.params.HKDFParameters;


public class Client {
    private InMemoryBulletinBoard board;
    private SecretKey secretKey;
    private int index;
    private byte[] token;

    private final int tokenLength= 32;
    private final int saltLength=32;
    private final int idxLength=Integer.BYTES;

    public Client(InMemoryBulletinBoard board, ChannelState state) {
        this.board = board;
        secretKey= state.key();
        index= state.index();
        token= state.token();

    }


    public void send(String message) throws NoSuchPaddingException, NoSuchAlgorithmException, InvalidKeyException, IllegalBlockSizeException, BadPaddingException {
        SecureRandom random = new SecureRandom();

        // genereer random volgende index
        int nextIdx = random.nextInt(board.getCellCount());
        // genereer random volgende token
        byte[] nextToken = new byte[saltLength];
        random.nextBytes(nextToken);
        // genereer een salt voor de volgende key
        byte[] salt = new byte[saltLength];
        random.nextBytes(salt);

        // encrypteer message, nextIdx en nextToken (en salt voor KDF)
        Cipher cipher = Cipher.getInstance("AES");
        cipher.init(Cipher.ENCRYPT_MODE, secretKey);

        // origineel bericht, nextIdx en token, salt tot 1 byte array
        // converteer de message naar bytes + alloceer exacte capaciteit en vul in
        byte[] messageBytes = message.getBytes(StandardCharsets.UTF_8);
        byte[] combined = ByteBuffer.allocate(
                        messageBytes.length + Integer.BYTES + nextToken.length + salt.length)
                .put(messageBytes)
                .putInt(nextIdx)
                .put(nextToken)
                .put(salt)
                .array();

        byte[] encryptedMsg = cipher.doFinal(combined);

        // write encrypted message op index met hash van token naar bulletin board
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        board.add(index, encryptedMsg, md.digest(token));

        // overschrijf huidige index en token met volgende
        index = nextIdx;
        token = nextToken;

        // genereer nieuwe symmetrische key
        secretKey = KeyDerivation.deriveKey(secretKey, salt);

    }

    public void receive() throws NoSuchPaddingException, NoSuchAlgorithmException, InvalidKeyException, IllegalBlockSizeException, BadPaddingException {
        Optional<byte[]> optionalU = board.get(index, token);

        if (optionalU.isEmpty()) {
            return;
        }

        byte[] u = optionalU.get();

        // decrypt
        // u bestaat uit 4 delen:
        // 1: message (variabele lengte)
        // 2: nextIndex (Integer.BYTES lengte)
        // 3: nextToken (32 bytes)
        // 4: salt (32 bytes)

        Cipher cipher = Cipher.getInstance("AES");
        cipher.init(Cipher.DECRYPT_MODE, secretKey);

        byte[] decryptedCombined = cipher.doFinal(u);

        int messageLength = decryptedCombined.length - idxLength - tokenLength - saltLength;

        if (messageLength < 0) throw new IllegalStateException("Decrypted data is te kort");

        int offset = 0;

        byte[] decryptedMsg = Arrays.copyOfRange(decryptedCombined, offset, offset += messageLength);
        byte[] decryptedIdx = Arrays.copyOfRange(decryptedCombined, offset, offset += Integer.BYTES);
        byte[] decryptedToken = Arrays.copyOfRange(decryptedCombined, offset, offset += tokenLength);
        byte[] decryptedSalt = Arrays.copyOfRange(decryptedCombined, offset, offset += saltLength);

        int nextIdx = ByteBuffer.wrap(decryptedIdx).getInt();
        String message = new String(decryptedMsg);

        index = nextIdx;
        token = decryptedToken;

        secretKey = KeyDerivation.deriveKey(secretKey, decryptedSalt);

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
