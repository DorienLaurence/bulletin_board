import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/** Gedragstests zonder externe testbibliotheken; fouten geven een niet-nul exitcode. */
public final class BulletinBoardTest {
    private static int passed;

    private BulletinBoardTest() { }

    public static void main(String[] args) throws Exception {
        run("SHA-256 komt overeen met de bekende abc-testvector", BulletinBoardTest::knownHash);
        run("Lege cel geeft geen bericht", BulletinBoardTest::emptyCell);
        run("Get geeft de waarde terug en verwijdert die", BulletinBoardTest::getRemoves);
        run("Verkeerd token laat opgeslagen berichten staan", BulletinBoardTest::wrongToken);
        run("Meerdere berichten in dezelfde cel blijven apart", BulletinBoardTest::sameCell);
        run("Verschillende cellen blijven apart", BulletinBoardTest::differentCells);
        run("De opgeslagen hash is geen vervanging voor het token", BulletinBoardTest::hashIsNotToken);
//        run("Indices worden correct modulo n afgebeeld", BulletinBoardTest::moduloIndices);
        run("Een identiek aanwezig paar wordt niet verdubbeld", BulletinBoardTest::duplicatePair);
        run("Dezelfde tag met verschillende waarden overschrijft niets", BulletinBoardTest::sameTag);
        run("Invoerarrays kunnen opslag achteraf niet wijzigen", BulletinBoardTest::defensiveCopies);
        run("Een lege waarde is te onderscheiden van geen bericht", BulletinBoardTest::emptyValue);
        run("Ongeldige invoer wordt geweigerd zonder berichtverlies", BulletinBoardTest::invalidInputs);
        run("Een gestolen token laat Eve het bericht verwijderen", BulletinBoardTest::stolenToken);
        run("Opnieuw toevoegen na get is toegestaan: geen replayfilter", BulletinBoardTest::reinsertAfterGet);
        run("32 gelijktijdige lezers ontvangen samen precies een bericht", BulletinBoardTest::concurrentReaders);
        run("Gelijktijdige schrijvers verliezen geen verschillende berichten", BulletinBoardTest::concurrentWriters);
        run("Gelijktijdige identieke adds bewaren een enkel paar", BulletinBoardTest::concurrentDuplicates);
        System.out.println("GESLAAGD: " + passed + " tests.");
    }

    private static void knownHash() {
        byte[] expected = HexFormat.of().parseHex("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
        require(Arrays.equals(expected, Tags.fromToken(bytes("abc"))), "Onjuiste SHA-256");
    }

    private static void emptyCell() {
        require(new InMemoryBulletinBoard(5).get(2, bytes("x")).isEmpty(), "Lege cel gaf een waarde");
    }

    private static void getRemoves() {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        put(board, 2, "v", "x");
        expectValue(board.get(2, bytes("x")), "v");
        require(board.get(2, bytes("x")).isEmpty(), "Bericht bleef staan");
    }

    private static void wrongToken() {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        put(board, 2, "v", "x");
        require(board.get(2, bytes("verkeerd")).isEmpty(), "Verkeerd token werkte");
        expectValue(board.get(2, bytes("x")), "v");
    }

    private static void sameCell() {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        put(board, 2, "bob", "x");
        put(board, 2, "carol", "y");
        expectValue(board.get(2, bytes("y")), "carol");
        expectValue(board.get(2, bytes("x")), "bob");
    }

    private static void differentCells() {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        put(board, 1, "eerste", "x");
        put(board, 2, "tweede", "x");
        require(board.get(3, bytes("x")).isEmpty(), "Verkeerde cel gaf een waarde");
        expectValue(board.get(2, bytes("x")), "tweede");
        expectValue(board.get(1, bytes("x")), "eerste");
    }

    private static void hashIsNotToken() {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        byte[] token = bytes("x");
        byte[] tag = Tags.fromToken(token);
        board.add(2, bytes("v"), tag);
        require(board.get(2, tag).isEmpty(), "Get accepteerde de hash als token");
        expectValue(board.get(2, token), "v");
    }

    private static void moduloIndices() {
        BulletinBoard board = new InMemoryBulletinBoard(10);
        put(board, 17, "a", "x");
        expectValue(board.get(7, bytes("x")), "a");
        put(board, -1, "b", "x");
        expectValue(board.get(9, bytes("x")), "b");
        put(board, Integer.MIN_VALUE, "c", "x");
        expectValue(board.get(2, bytes("x")), "c");
        put(board, Integer.MAX_VALUE, "d", "x");
        expectValue(board.get(7, bytes("x")), "d");
        BulletinBoard singleCell = new InMemoryBulletinBoard(1);
        put(singleCell, 123, "e", "x");
        expectValue(singleCell.get(-456, bytes("x")), "e");
    }

    private static void duplicatePair() {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        put(board, 2, "v", "x");
        put(board, 7, "v", "x");
        expectValue(board.get(2, bytes("x")), "v");
        require(board.get(2, bytes("x")).isEmpty(), "Identiek paar werd dubbel opgeslagen");
    }

    private static void sameTag() {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        put(board, 2, "eerste", "x");
        put(board, 2, "tweede", "x");
        expectValue(board.get(2, bytes("x")), "eerste");
        expectValue(board.get(2, bytes("x")), "tweede");
        require(board.get(2, bytes("x")).isEmpty(), "Onverwacht derde bericht");
    }

    private static void defensiveCopies() {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        byte[] value = bytes("v");
        byte[] tag = Tags.fromToken(bytes("x"));
        board.add(2, value, tag);
        value[0] = 0;
        Arrays.fill(tag, (byte) 0);
        expectValue(board.get(2, bytes("x")), "v");
    }

    private static void emptyValue() {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        board.add(2, new byte[0], Tags.fromToken(bytes("x")));
        Optional<byte[]> result = board.get(2, bytes("x"));
        require(result.isPresent() && result.orElseThrow().length == 0, "Lege bytes verward met ontbrekend bericht");
        require(board.get(2, bytes("x")).isEmpty(), "Lege waarde bleef staan");
    }

    private static void invalidInputs() throws Exception {
        expectThrows(IllegalArgumentException.class, () -> new InMemoryBulletinBoard(0));
        expectThrows(IllegalArgumentException.class, () -> new InMemoryBulletinBoard(-1));
        BulletinBoard board = new InMemoryBulletinBoard(5);
        put(board, 2, "v", "x");
        expectThrows(NullPointerException.class, () -> board.add(2, null, Tags.fromToken(bytes("x"))));
        expectThrows(NullPointerException.class, () -> board.add(2, bytes("v"), null));
        for (int length : new int[] {0, 1, 31, 33}) {
            expectThrows(IllegalArgumentException.class, () -> board.add(2, bytes("v"), new byte[length]));
        }
        expectThrows(NullPointerException.class, () -> board.get(2, null));
        expectThrows(IllegalArgumentException.class, () -> board.get(2, new byte[0]));
        expectValue(board.get(2, bytes("x")), "v");
    }

    private static void stolenToken() {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        put(board, 2, "ondoorzichtige-bytes", "gestolen-token");
        // Het bord kent geen identiteiten en controleert geen decryptiesleutel.
        expectValue(board.get(2, bytes("gestolen-token")), "ondoorzichtige-bytes");
        require(board.get(2, bytes("gestolen-token")).isEmpty(), "Bob kon na Eve nog ophalen");
    }

    private static void reinsertAfterGet() {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        put(board, 2, "v", "x");
        expectValue(board.get(2, bytes("x")), "v");
        put(board, 2, "v", "x");
        expectValue(board.get(2, bytes("x")), "v");
    }

    private static void concurrentReaders() throws Exception {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        put(board, 2, "v", "x");
        ExecutorService pool = Executors.newFixedThreadPool(32);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Optional<byte[]>>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < 32; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    return board.get(2, bytes("x"));
                }));
            }
            start.countDown();
            int winners = 0;
            for (Future<Optional<byte[]>> future : futures) {
                Optional<byte[]> result = future.get(10, TimeUnit.SECONDS);
                if (result.isPresent()) {
                    expectValue(result, "v");
                    winners++;
                }
            }
            require(winners == 1, "Aantal succesvolle lezers: " + winners);
        } finally {
            start.countDown();
            pool.shutdownNow();
        }
    }

    private static void concurrentWriters() throws Exception {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        parallelAdds(board, false);
        for (int i = 0; i < 64; i++) {
            expectValue(board.get(2, bytes("token-" + i)), "waarde-" + i);
        }
    }

    private static void concurrentDuplicates() throws Exception {
        BulletinBoard board = new InMemoryBulletinBoard(5);
        parallelAdds(board, true);
        expectValue(board.get(2, bytes("token-0")), "waarde-0");
        require(board.get(2, bytes("token-0")).isEmpty(), "Concurrente duplicates bleven staan");
    }

    private static void parallelAdds(BulletinBoard board, boolean identical) throws Exception {
        ExecutorService pool = Executors.newFixedThreadPool(16);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < 64; i++) {
                final int id = identical ? 0 : i;
                futures.add(pool.submit(() -> {
                    start.await();
                    put(board, 2, "waarde-" + id, "token-" + id);
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> future : futures) {
                future.get(10, TimeUnit.SECONDS);
            }
        } finally {
            start.countDown();
            pool.shutdownNow();
        }
    }

    private static void put(BulletinBoard board, int index, String value, String token) {
        board.add(index, bytes(value), Tags.fromToken(bytes(token)));
    }

    private static byte[] bytes(String value) {
        // Korte teksttokens zijn uitsluitend voor voorspelbare tests.
        return value.getBytes(StandardCharsets.UTF_8);
    }

    private static void expectValue(Optional<byte[]> actual, String expected) {
        require(actual.isPresent(), "Verwachte waarde ontbreekt: " + expected);
        require(Arrays.equals(actual.orElseThrow(), bytes(expected)), "Onjuiste waarde voor " + expected);
    }

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    private static void expectThrows(Class<? extends Throwable> type, CheckedRunnable action) throws Exception {
        try {
            action.run();
        } catch (Throwable exception) {
            if (type.isInstance(exception)) {
                return;
            }
            throw new AssertionError("Verwacht " + type.getSimpleName() + ", kreeg " + exception, exception);
        }
        throw new AssertionError("Verwachte uitzondering bleef uit: " + type.getSimpleName());
    }

    private static void run(String name, CheckedRunnable test) throws Exception {
        test.run();
        passed++;
        System.out.println("OK " + passed + " - " + name);
    }

    @FunctionalInterface
    private interface CheckedRunnable {
        void run() throws Exception;
    }
}
