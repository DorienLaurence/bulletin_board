import javax.crypto.Cipher;
import javax.crypto.NoSuchPaddingException;
import javax.crypto.SecretKey;
import javax.crypto.spec.SecretKeySpec;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import org.bouncycastle.crypto.digests.SHA256Digest;
import org.bouncycastle.crypto.generators.HKDFBytesGenerator;
import org.bouncycastle.crypto.params.HKDFParameters;


public class Client {
    private InMemoryBulletinBoard board;
    private SecretKey secretKey;
    private int index;
    private byte[] token;
    private byte[] salt = new byte[32];
    private byte[] info;

    public void send(String message) throws NoSuchPaddingException, NoSuchAlgorithmException, InvalidKeyException {
        SecureRandom random = new SecureRandom();

        // genereer random volgende index
        int nextIdx = random.nextInt(board.getCellCount());
        // genereer random volgende token
        byte[] nextToken = new byte[32];
        random.nextBytes(nextToken);

        // encrypteer message, nextIdx en nextToken
        Cipher cipher = Cipher.getInstance("AES");
        cipher.init(Cipher.ENCRYPT_MODE, secretKey);

        // origineel bericht, nextIdx en token tot 1 byte array
        byte[] combined = new byte [message.length() + nextToken.length + Integer.BYTES + salt.length + info.length];
        System.arraycopy(message.getBytes(), 0, combined, 0, message.length());
        System.arraycopy(nextIdx, 0, combined, message.length(), Integer.BYTES);
        System.arraycopy(nextToken, 0, combined, message.length() + Integer.BYTES, nextToken.length);
        System.arraycopy(salt, 0, combined, message.length() + Integer.BYTES + nextToken.length, salt.length);
        System.arraycopy(info, 0, combined, message.length() + Integer.BYTES + nextToken.length + salt.length, info.length);

        byte[] encryptedMsg = cipher.update(combined);

        // write encrypted message op index met hash van token naar bulletin board
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        board.add(index, encryptedMsg, md.digest(token));

        // overschrijf huidige index en token met volgende
        index = nextIdx;
        token = nextToken;

        // genereer nieuwe symmetrische key
        random.nextBytes(salt);
        info = "bulletin-board-next-message".getBytes();
        secretKey = KeyDerivation.deriveKey(secretKey, salt, info);

    }
}

class KeyDerivation {
    private static final SecureRandom RANDOM = new SecureRandom();

    public static SecretKey deriveKey(SecretKey previousKey, byte[] salt, byte[] info) {
        byte[] ikm = previousKey.getEncoded();



        HKDFBytesGenerator hkdf = new HKDFBytesGenerator(new SHA256Digest());
        hkdf.init(new HKDFParameters(ikm, salt, info));

        byte[] newKey = new byte[32];
        hkdf.generateBytes(newKey, 0, newKey.length);

        return new SecretKeySpec(newKey, "AES");
    }
}
