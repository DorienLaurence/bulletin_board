import javax.crypto.BadPaddingException;
import javax.crypto.IllegalBlockSizeException;
import javax.crypto.NoSuchPaddingException;
import javax.crypto.SecretKey;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.rmi.NotBoundException;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.RMISocketFactory;
import java.security.*;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

import static java.lang.System.console;

public class BBClient {
    private String name;
    private final int tokenLength= 32;
    private final int saltLength=32;

    private final int totalCells;

    private final List<ServerHandle> servers= new ArrayList<>();
    private static final HashMap<String,ClientChannels> contacts= new HashMap<>();
    private static final String COMMANDS = "/send <contact> <message> | /read <contact> | /add <contact> | /quit";
    private final Path stateDirectory;

    //hou de message bij die verzonden werd en message die ontvangen werd
    record ClientChannels(ChannelState send, ChannelState receive, byte[] pendingSend,  BulletinBoard.PeekedMessage pendingReceive){ }

    static final class ServerHandle {
        final String host;
        final int port;
        private BulletinBoard stub;

        ServerHandle(String hostPort) {
            String[] parts = hostPort.trim().split(":",-1);
            if (parts.length != 2 || parts[0].isBlank()) {
                throw new IllegalArgumentException("Expected host:port in SERVERS: " + hostPort);
            }
            this.host = parts[0];
            this.port = Integer.parseInt(parts[1]);
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("Invalid port in SERVERS: " + hostPort);
            }
        }

        BulletinBoard stub() throws RemoteException, NotBoundException, InterruptedException {
            if(stub!=null){
                return stub;
            }
            int attempts =Config.envInt("STARTUP_ATTEMPTS", 60);
            int delayMs =Config.envInt("RETRY_DELAY_MS", 250);

            for(int i=1; i <=attempts; i++){
                try{
                    reconnect();
                    System.out.println("RECONNECTED to " + host);
                    return stub;
                }catch(RemoteException | NotBoundException e){
                    System.out.println("RETRY " + i + " host="+host+" error=" + e.getClass().getSimpleName());
                    if (i == attempts) {
                        throw e;
                    }
                    long jitter = ThreadLocalRandom.current().nextLong(0, 100);
                    Thread.sleep(delayMs + jitter);
                    delayMs = Math.min(delayMs * 2, 2000);
                }
            }
            throw new IllegalStateException("Unexpected reconnect state");
        }
        public void invalidate() {
            stub = null;
        }
        public void reconnect() throws RemoteException, NotBoundException {
            stub= lookup(host, port);
        }

        @Override
        public String toString() {
            return host + ":" + port;
        }
    }

    public BBClient(String name, String serverList, Path stateDirectory) {
        this.name=name;
        this.stateDirectory = stateDirectory;


        for (String address: serverList.split(",",-1)) {
            ServerHandle server = new ServerHandle(address);
            servers.add(server);
        }
        int cellsPerPartition = Config.envInt("CELLCOUNT", Config.CELLS_PER_PARTITION);
        totalCells = Config.envInt("TOTAL_CELLS", Math.multiplyExact(servers.size(), cellsPerPartition));
        if (totalCells <= 0) {
            throw new IllegalArgumentException("TOTAL_CELLS must be positive");
        }
    }


    public static synchronized void addContact(String username, ClientChannels initial) {
        ChannelFiles.validateName(username);
        if (username.isBlank() || username.chars().anyMatch(Character::isWhitespace) || username.contains("=")) {
            throw new IllegalArgumentException("Contact names must contain neither whitespace nor equals signs");
        }
        Objects.checkIndex(initial.send().index(), Config.TOTAL_CELLS);
        Objects.checkIndex(initial.receive().index(), Config.TOTAL_CELLS);

        if (contacts.putIfAbsent(username, initial) != null) {
            throw new IllegalArgumentException("Contact already exists: " + username);
        }
    }

    private synchronized void loadContact(String user, Path initialFile) throws IOException {
        ChannelFiles.validateName(user);
        Path saved = stateFile(user);
        ClientChannels state = ChannelFiles.load(Files.notExists(saved) ? initialFile : saved);
        Objects.checkIndex(state.send().index(), totalCells);
        Objects.checkIndex(state.receive().index(), totalCells);

        if (contacts.putIfAbsent(user, state) != null) {
            throw new IllegalArgumentException("Contact already exists: " + user);
        }
    }
    private Path stateFile(String user) {
        return stateDirectory.resolve(user + ".properties");
    }

    private void saveContact(String user, ClientChannels state) throws IOException {
        ChannelFiles.saveState(stateFile(user), state);
        contacts.put(user, state);
    }

    static BulletinBoard lookup(String host, int port) throws RemoteException, NotBoundException {
        Registry registry = LocateRegistry.getRegistry(host, port);
        return (BulletinBoard) registry.lookup(BBServer.BINDING);
    }


    private void write(String message){
        System.out.println(name+ ": "+ message);
    }

    int partitionOf(int cell) {
        return Math.floorMod(cell, servers.size());
    }

    private ClientChannels getClientChannelsUser(String user) {
        ClientChannels contact = contacts.get(user);
        if (contact == null) {
            throw new IllegalArgumentException("Unknown local contact: " + user);
        }
        return contact;
    }

    private synchronized void retryPendingSends() throws Exception {
        for (String user : contactNames()) {
            retrySend(user);
        }
    }

    public synchronized void send(String message, String sendToUser) throws Exception {
        if (!retrySend(sendToUser)) {
            System.out.printf("[%s] The previous send to %s is still pending. The new message was rejected.%n", name, sendToUser);
            return;
        }
        ClientChannels contact = getClientChannelsUser(sendToUser);
        ChannelState sendState = contact.send();
        SecretKey secretKeySend= sendState.key();
//        int indexSend= sendState.index();
//        byte[] tokenSend= sendState.token();

        SecureRandom random = new SecureRandom();

        // genereer random volgende index
        int nextIdx = random.nextInt(Config.TOTAL_CELLS);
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

        //lokaal geencrypteerde message opslaan: hier kan je alle info uit halen om bij crash de message opnieuw te sturen
        // En als gelukt is, de volgende toestand te herstellen.
        saveContact(sendToUser, new ClientChannels(sendState, contact.receive, encrypted, contact.pendingReceive));
        retrySend(sendToUser);
    }

    private ChannelState nextState(ChannelState current, MessagePacket packet) {
        Objects.checkIndex(packet.nextIndex(), totalCells);
        return new ChannelState(KeyDerivation.deriveKey(current.key(), packet.salt()), packet.nextIndex(), packet.nextToken());
    }

    public boolean retrySend(String sendToUser) throws InvalidAlgorithmParameterException, NoSuchPaddingException, IllegalBlockSizeException, NoSuchAlgorithmException, BadPaddingException, InvalidKeyException, IOException {
        //Net zoals bij gewone send, state pakken
        // + CHECK EERST OF ER NOG EEN LOPENDE ZENDING BEZIG IS
        ClientChannels currentState = getClientChannelsUser(sendToUser);
        byte[] encrypted = currentState.pendingSend();
        if (encrypted == null) {
            return true;
        }

        //sendState uit opgeslagen state
        ChannelState sendState = currentState.send();
        SecretKey secretKeySend= sendState.key();
        int indexSend= sendState.index();
        byte[] tokenSend= sendState.token();

        //info over nieuwe sendState, uit encryptedMessage -> next
        MessagePacket packet = MessagePacket.decode(MessageCipher.decrypt(secretKeySend, encrypted));
        ChannelState next = nextState(sendState, packet);
        byte[] ackSecret = packet.ackSecret();

        int partition= partitionOf(indexSend);
        ServerHandle server= servers.get(partition);

        System.out.println("Send message on index: "+ indexSend);
        //plaats op board en hash token & bevestiging
        try{
            BulletinBoard board = server.stub();
            System.out.printf(
                    "[%s] ADD to=%s index=%d partition=%d%n",
                    name,
                    sendToUser,
                    indexSend,
                    partition
            );
            //geef index en token mee van huidige state, en dezelfde ackSecret als in de packet
            board.add(indexSend, encrypted, Tags.fromToken(tokenSend), Tags.fromToken(ackSecret));
            // nieuwe symmetrische key, index, token, wordt rechtstreeks in een nieuwe ChannelState NEXT gestoken adv. functie nextState

        }
        catch(RemoteException | NotBoundException | WrongPartitionException e){
            server.invalidate();
            System.out.println("ERROR partition=" + partition + " " + e.getClass().getSimpleName());
            return false;

        }catch(InterruptedException e ){
            Thread.currentThread().interrupt();
            return false;
        }

        //Update de nieuwe toestand naar next en verwijder de Pending Message
        saveContact(sendToUser, new ClientChannels(next, currentState.receive(), null, currentState.pendingReceive()));
        return true;
    }

    public synchronized Optional<String> receive(String fromUser) throws Exception {
        //Net zoals bij gewone send, state pakken
        ClientChannels currentState = getClientChannelsUser(fromUser);
        ChannelState receiveState = currentState.receive();

        SecretKey secretKeyReceive= receiveState.key();
        int indexReceive= receiveState.index();
        byte[] tokenReceive= receiveState.token();

        int partition= partitionOf(indexReceive);
        ServerHandle server= servers.get(partition);

        //vooraleer volgend bericht wordt ontvangen en verwijdert
        //+ CHECK EERST OF ER NOG EEN LOPENDE ZENDING BEZIG IS
        BulletinBoard.PeekedMessage pending = currentState.pendingReceive();
        boolean noPending = pending == null;

        try {
            BulletinBoard board= server.stub();

            //geen lopende zending, dus haal message opnieuw message op
            if (noPending) {
                pending = board.get(receiveState.index(), receiveState.token());
                System.out.printf(
                        "[%s] GET from=%s index=%d result=%s%n",
                        name,
                        fromUser,
                        indexReceive,
                        pending!=null ? "MESSAGE" : "EMPTY"
                );
                if (pending == null) {
                    return Optional.empty();
                }
            }

            byte[] ciphertext = pending.message();
            UUID messageId= pending.id();

            byte[] combinedPlaintext =MessageCipher.decrypt(secretKeyReceive, ciphertext);
            MessagePacket messagePacket= MessagePacket.decode(combinedPlaintext);
            String message= messagePacket.message();
            int nextIdx= messagePacket.nextIndex();
            byte[] nextToken= messagePacket.nextToken();

            //volgende state bepalen adv. encrypted message en huidge state
            ChannelState next = nextState(receiveState, messagePacket);

            //Sla toestand opnieuw op als nieuwe messgage is opgehaald.
            if (noPending) {
                saveContact(fromUser, new ClientChannels(currentState.send(), receiveState, currentState.pendingSend(), pending));
            }

            if(!board.ack(indexReceive,messageId, messagePacket.ackSecret())){
                throw new IllegalStateException("The bulletin board did not acknowledge the retrieved message");
            }

            System.out.printf(
                    "[%s] RECEIVE STATE UPDATED from=%s nextIndex=%d%n",
                    name,
                    fromUser,
                    nextIdx
            );

            //ACK is gelukt, dus sla nieuwe toestand op
            saveContact(fromUser, new ClientChannels(currentState.send(), next, currentState.pendingSend(), null));
            return Optional.of(message);
        }
        catch(RemoteException | NotBoundException e){
                server.invalidate();
                System.out.println("ERROR partition=" + partition + " " + e.getClass().getSimpleName());
                return Optional.empty(); // ga uit de functie want je kan niet lezen vd server
        }
    }

    static void installConnectTimeout(int timeoutMs) throws IOException {
        if (timeoutMs <= 0) {
            throw new IllegalArgumentException("CONNECT_TIMEOUT_MS must be positive");
        }
        RMISocketFactory.setSocketFactory(new RMISocketFactory() {
            @Override
            public Socket createSocket(String host, int port) throws IOException {
                Socket socket = new Socket();
                try {
                    socket.connect(new InetSocketAddress(host, port), timeoutMs);
                    return socket;
                } catch (IOException failure) {
                    try {
                        socket.close();
                    } catch (IOException closeFailure) {
                        failure.addSuppressed(closeFailure);
                    }
                    throw failure;
                }
            }

            @Override
            public ServerSocket createServerSocket(int port) throws IOException {
                return new ServerSocket(port);
            }
        });
    }


    static void run() throws Exception{
        Path contactsDirectory = Path.of(Config.require("CONTACTS_DIR"));
        Path stateDirectory = Path.of(Config.env("CLIENT_STATE_DIR", contactsDirectory.resolve(".state").toString()));

        Files.createDirectories(stateDirectory);

        String serverList = Config.env("SERVERS", "localhost:1099,localhost:1100,localhost:1101");
        String mode = Config.env("MODE", "auto");
        String name = Config.require("CLIENT_NAME");
        Log.info("name=%s mode=%s SERVERS=%s%s", name, mode, serverList,
                System.getenv("SERVERS") == null ? " (default: SERVERS is not set)" : "");
        installConnectTimeout(Config.envInt("CONNECT_TIMEOUT_MS", 5000));

        System.out.printf("[%s] Verbonden met het bord, modus %s%n", name, mode);

        BBClient client= new BBClient(name, serverList, stateDirectory);
        Log.info("connected to %d servers: %s", client.servers.size(), client.servers);

        try (var files = Files.list(contactsDirectory)) {
            for (Path file : files.filter(Files::isRegularFile).sorted().toList()) {
                String filename = file.getFileName().toString();
                if (filename.endsWith(".properties")) {
                    String user = filename.substring(0, filename.length() - ".properties".length());
                    //niet meer addContact(user, ChannelFiles.load(file)); -> nu wordt eerst gecheckt of state-file aanwezig anders intial
                    client.loadContact(user, file);
                }
            }
        }
        //opnieuw proberen van mislukte sends
        client.retryPendingSends();

        switch(mode){
            case "manual" -> client.interactive(contactsDirectory);
            case "auto" -> client.automatic(Config.envInt("INTERVAL_MS",500));
            case "send" -> client.autoSend(Config.envInt("INTERVAL_MS",1_000));
            case "read" -> client.autoRead(Config.envInt("INTERVAL_MS",1_000));
            default -> throw new IllegalStateException("Unknown client mode: " + mode);
        }

    }

    public void poll() throws Exception {
        try{
            for (String fromUser : contactNames()) {
                readAndPrint(fromUser);
            }
        }catch(GeneralSecurityException | RemoteException | RuntimeException | NotBoundException failure){
            System.err.printf("[%s] Automatic receive stopped: %s%n", name, failure);
            Log.info("[%s] Automatic receive stopped: %s%n", name, failure);
            throw new IllegalStateException(failure);
        }
    }

    private synchronized void readAndPrint(String fromUser) throws Exception {
        Optional<String> message = receive(fromUser);
        message.ifPresent(s -> System.out.println(fromUser + " : " + s));
    }

    private void interactive(Path contactsDirectory) throws Exception {
        System.out.println(COMMANDS);
        BufferedReader input= new BufferedReader(new InputStreamReader(System.in));

        while(true){
            System.out.println();
            System.out.print("> ");
            System.out.flush();
            String line= input.readLine();
            if (line == null || line.equals("/quit")) {
                return;
            }
            String[] w = line.trim().split("\\s+", 3);
            try {
                if (w[0].equals("/read") && w.length == 1) {
                    poll();
                } else if(w[0].equals("/read") && w.length == 2) {
                    readAndPrint(w[1]);
                } else if(w[0].equals("/send") && w.length == 3) {
                    send(w[2], w[1]);
                } else if (w[0].equals("/add") && w.length == 2) {
                    String user = w[1];
                    ChannelFiles.validateName(user);
                    loadContact(user, contactsDirectory.resolve(user + ".properties"));
                    System.out.println("Contact toegevoegd: " + user);
                } else if (!w[0].isEmpty()) {
                    System.out.println(COMMANDS);
                }
            }catch (Exception e) {
                System.out.println("error: " + e);
            }
        }
    }

    private void automatic(int intervalMs) throws Exception {
        if (intervalMs <= 0) {
            throw new IllegalArgumentException("INTERVAL_MS must be positive");
        }
        int idxReceiver= 0;
        long number=1;

        while(true){
            List<String> recipients = contactNames();
            if(!recipients.isEmpty()){
                String receiver = recipients.get(idxReceiver % recipients.size());
                send("Automatisch bericht "+ number + " van " + name, receiver);
                number++;
                poll();
                idxReceiver= (idxReceiver+1)% recipients.size();
                System.out.println("\n");
            }
            Thread.sleep(intervalMs);

        }
    }

    private void autoRead(int intervalsMs) throws Exception {
        if (intervalsMs <= 0) {
            throw new IllegalArgumentException("INTERVAL_MS must be positive");
        }
        int idxReceiver= 0;
        long number=1;
        while(true){
            List<String> recipients = contactNames();
            if(!recipients.isEmpty()){
                poll();
                Log.info("Read message %d", number);
                number++;
            }
            Thread.sleep(intervalsMs);
        }
    }

    private void autoSend(int intervalsMs) throws Exception {
        if (intervalsMs <= 0) {
            throw new IllegalArgumentException("INTERVAL_MS must be positive");
        }
        int idxReceiver= 0;
        long number=1;
        while(true){
            List<String> recipients = contactNames();
            if(!recipients.isEmpty()){
                String receiver = recipients.get(idxReceiver % recipients.size());
                send("Automatisch bericht "+ number + " van " + name, receiver);
                number++;
                idxReceiver= (idxReceiver+1)% recipients.size();
            }
            Thread.sleep(intervalsMs);
        }
    }


    private synchronized List<String> contactNames() {
        return List.copyOf(contacts.keySet());
    }


}


