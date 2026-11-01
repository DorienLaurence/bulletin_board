import java.security.SecureRandom;
import java.util.HexFormat;
import java.util.Optional;

public final class Demo {
    private Demo() { }

    public static void main(String[] args) {
        BulletinBoard board = new InMemoryBulletinBoard(100);
        SecureRandom random = new SecureRandom();

        byte[] bobToken = new byte[32];
        byte[] carolToken = new byte[32];
        byte[] wrongToken = new byte[32];

        //genereer random token
        random.nextBytes(bobToken);
        random.nextBytes(carolToken);
        random.nextBytes(wrongToken);

        // Alleen testbytes. ciphertext v. client: gesleuteld bericht
        byte[] bobValue = HexFormat.of().parseHex("8f03a120c7");
        byte[] bobValue2 = HexFormat.of().parseHex("6767676767");
        byte[] carolValue = HexFormat.of().parseHex("4eab9320d1");


        board.add(17, bobValue, Tags.fromToken(bobToken));
        board.add(17, bobValue2, Tags.fromToken(bobToken));
        board.add(17, carolValue, Tags.fromToken(carolToken));
        System.out.println("2 berichten toegevoegd aan cel 17 \n");

        System.out.println(board.toString());

        show("Verkeerd token", board.get(17, wrongToken));
        show("Bob haalt zijn bericht op", board.get(17, bobToken));
        show("Bob probeert hetzelfde nogmaals", board.get(17, bobToken));
        show("Bob probeert hetzelfde nogmaals", board.get(17, bobToken));
        show("Carols bericht is nog aanwezig", board.get(17, carolToken));
    }

    private static void show(String label, Optional<byte[]> result) {
        System.out.println(label + ": " + result.map(HexFormat.of()::formatHex).orElse("geen bericht"));
    }
}
