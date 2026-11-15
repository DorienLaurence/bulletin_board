import javax.crypto.*;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.SecretKeySpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.*;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;

import org.bouncycastle.crypto.digests.SHA256Digest;
import org.bouncycastle.crypto.generators.HKDFBytesGenerator;
import org.bouncycastle.crypto.params.HKDFParameters;
import org.bouncycastle.jce.spec.ElGamalParameterSpec;


public class Client {
    private InMemoryBulletinBoard board;
    private SecretKey secretKey;
    private int index;
    private byte[] token;

    private final int tokenLength= 32;
    private final int saltLength=32;
    private final int idxLength=Integer.BYTES;
    private final int ivLength=12;
    private final int tagLength=128;
    private static final String ALGORITHM= "AES/GCM/NoPadding";

    public Client(InMemoryBulletinBoard board, ChannelState state) {
        this.board = board;
        secretKey= state.key();
        index= state.index();
        token= state.token();

    }


    public void send(String message) throws NoSuchPaddingException, NoSuchAlgorithmException, InvalidKeyException, IllegalBlockSizeException, BadPaddingException, InvalidAlgorithmParameterException {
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

        byte[] iv = new byte[ivLength];
        random.nextBytes(iv);

        Cipher cipher = Cipher.getInstance(ALGORITHM);
        cipher.init(Cipher.ENCRYPT_MODE, secretKey,new GCMParameterSpec(tagLength, iv));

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

        //Na encrypted message nog iv toevoegen
        byte [] encryptedMsgAndIV = ByteBuffer.allocate(iv.length + encryptedMsg.length)
                .put(iv)
                .put(encryptedMsg)
                .array();

        // write encrypted message op index met hash van token naar bulletin board
        MessageDigest md = MessageDigest.getInstance("SHA-256");
        board.add(index, encryptedMsgAndIV, md.digest(token));

        // overschrijf huidige index en token met volgende
        index = nextIdx;
        token = nextToken;

        // genereer nieuwe symmetrische key
        secretKey = KeyDerivation.deriveKey(secretKey, salt);

    }

    public void receive() throws NoSuchPaddingException, NoSuchAlgorithmException, InvalidKeyException, IllegalBlockSizeException, BadPaddingException, InvalidAlgorithmParameterException {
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

        int offset = 0;
        byte[] iv= Arrays.copyOfRange(u, offset, offset += ivLength);
        byte[] encryptedMsg = Arrays.copyOfRange(u, offset, u.length);

        Cipher cipher = Cipher.getInstance(ALGORITHM);
        cipher.init(Cipher.DECRYPT_MODE, secretKey, new GCMParameterSpec(tagLength, iv));

        byte[] decryptedCombined = cipher.doFinal(encryptedMsg);

        int messageLength = decryptedCombined.length - idxLength - tokenLength - saltLength;

        if (messageLength < 0) throw new IllegalStateException("Decrypted data is te kort");

        offset = 0;

        byte[] decryptedMsg = Arrays.copyOfRange(decryptedCombined, offset, offset += messageLength);
        byte[] decryptedIdx = Arrays.copyOfRange(decryptedCombined, offset, offset += Integer.BYTES);
        byte[] decryptedToken = Arrays.copyOfRange(decryptedCombined, offset, offset += tokenLength);
        byte[] decryptedSalt = Arrays.copyOfRange(decryptedCombined, offset, offset += saltLength);

        int nextIdx = ByteBuffer.wrap(decryptedIdx).getInt();
        String message = new String(decryptedMsg);

        System.out.println(message);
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
