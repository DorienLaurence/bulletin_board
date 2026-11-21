import javax.crypto.BadPaddingException;
import javax.crypto.IllegalBlockSizeException;
import javax.crypto.NoSuchPaddingException;
import java.security.InvalidAlgorithmParameterException;
import java.security.InvalidKeyException;
import java.security.NoSuchAlgorithmException;
import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Optional;

public class Demo2 {

    public static void main(String[] args) throws NoSuchPaddingException, IllegalBlockSizeException, NoSuchAlgorithmException, BadPaddingException, InvalidKeyException, InvalidAlgorithmParameterException {
        InMemoryBulletinBoard board = new InMemoryBulletinBoard(10);
        ChannelState lauToDorien= new ChannelState(board.getCellCount());
        ChannelState dorienToLau= new ChannelState(board.getCellCount());

        Client lau= new Client("Laurence",board,lauToDorien,dorienToLau );
        Client dorien= new Client("Dorien",board, dorienToLau,lauToDorien);

        lau.send("Dag Dorien, gelukkige verjaardag!!!");
        dorien.send("test1");
        lau.send("test2");
        System.out.println(board.toString());


        lau.receive();
        dorien.receive();
        lau.receive();
        dorien.receive();

    }

}
