import javax.crypto.*;
import javax.crypto.spec.GCMParameterSpec;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.security.InvalidAlgorithmParameterException;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Arrays;

final class MessageCipher {
    private final int TOKEN_LENGTH= 32;
    private final int saltLength=32;
    private final int idxLength=Integer.BYTES;
    private static final int IV_LENGTH=12;
    private static final int GCM_TAG_BITS=128;
    private static final String ALGORITHM= "AES/GCM/NoPadding";


    //Initialisatie van decryptor of encryptor
    //Mode: Cipher.DECRYPT_MODE / Cipher.ENCRYPT_MODE
    private static Cipher cipher(int mode, SecretKey key, byte[] iv) throws NoSuchPaddingException, NoSuchAlgorithmException, InvalidAlgorithmParameterException, InvalidKeyException {
        Cipher cipher = Cipher.getInstance(ALGORITHM);
        cipher.init(mode, key, new GCMParameterSpec(GCM_TAG_BITS, iv));
        return cipher;
    }

    static byte[] encrypt(SecretKey key, byte[] plaintextCombined, SecureRandom random) throws NoSuchPaddingException, NoSuchAlgorithmException, InvalidAlgorithmParameterException, InvalidKeyException, IllegalBlockSizeException, BadPaddingException {
        //initialiseer iv
        byte[] iv = new byte[IV_LENGTH];
        random.nextBytes(iv);

        //encrypteer: message || nextIdx || nextToken || bevestiging || salt
        byte[] ciphertext= cipher(Cipher.ENCRYPT_MODE, key, iv).doFinal(plaintextCombined);

        //Toevoegen iv
        byte[] encryptedMsgAndIV = ByteBuffer.allocate(iv.length + ciphertext.length)
                .put(iv)
                .put(ciphertext)
                .array();
        return encryptedMsgAndIV;
    }

    static byte[] decrypt(SecretKey key, byte[] encrypted) throws InvalidAlgorithmParameterException, NoSuchPaddingException, NoSuchAlgorithmException, InvalidKeyException, IllegalBlockSizeException, BadPaddingException {
        byte[] nonce = Arrays.copyOfRange(encrypted, 0, IV_LENGTH);
        byte[] ciphertext = Arrays.copyOfRange(encrypted, IV_LENGTH, encrypted.length);

        byte[] plaintext= cipher(Cipher.DECRYPT_MODE, key, nonce).doFinal(ciphertext);
        return plaintext;
    }

}
