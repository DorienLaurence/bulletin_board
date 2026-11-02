import javax.crypto.Cipher;
import javax.crypto.NoSuchPaddingException;
import javax.crypto.SecretKey;
import java.security.InvalidKeyException;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;

public class Client {
    private InMemoryBulletinBoard board;
    private SecretKey secretKey;
    private int index;
    private byte[] token;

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
        byte[] combined = new byte [message.length() + nextToken.length + Integer.BYTES];
        System.arraycopy(message.getBytes(), 0, combined, 0, message.length());
        System.arraycopy(nextIdx, 0, combined, message.length(), Integer.BYTES);
        System.arraycopy(nextToken, 0, combined, message.length() + Integer.BYTES, nextToken.length);

        byte[] encryptedMsg = cipher.update(combined);

        // write encrypted message op index met hash van token naar bulletin board
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        board.add(index, encryptedMsg, md.digest(token));

        // overschrijf huidige index en token met volgende
        index = nextIdx;
        token = nextToken;

        // genereer nieuwe symmetrische key

        // secretKey = KDF ( secretKey );

    }
}
