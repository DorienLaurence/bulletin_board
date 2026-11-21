import javax.crypto.KeyGenerator;
import javax.crypto.SecretKey;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.Objects;


final class ChannelState {
    static final int TOKEN_BYTES = 32;
    private static final int AES_KEY_BITS = 256;
    private static final SecureRandom RANDOM = new SecureRandom();

    private final SecretKey key;
    private final int index;
    private byte[] token;


    ChannelState(int cellCount) throws NoSuchAlgorithmException {
        if(cellCount <= 0) {
            throw new IllegalArgumentException("cellCount must be greater than 0");
        }
        KeyGenerator keyGenerator = KeyGenerator.getInstance("AES");
        keyGenerator.init(AES_KEY_BITS, RANDOM);
        key = keyGenerator.generateKey();
        index= RANDOM.nextInt(cellCount);
        token= new byte[TOKEN_BYTES];
        RANDOM.nextBytes(token);
    }

    //Deze constructor diende voor als we ChannelState object zouden willen bijhouden in client
    //ipv alles appart in client bijhouden zoals nu: indexReceive, tokenReceive, ....
    ChannelState(SecretKey key, int index, byte[] token) {
        this.key = Objects.requireNonNull(key, "key");
        Objects.requireNonNull(token, "token");

        if (token.length != TOKEN_BYTES) {
            throw new IllegalArgumentException("Het token moet 32 bytes zijn");
        }

        this.index = index;
        this.token = token.clone();
    }

    SecretKey key() {
        return key;
    }

    int index() {
        return index;
    }

    byte[] token() {
        return token.clone();
    }
}
