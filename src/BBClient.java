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
import java.rmi.NoSuchObjectException;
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
//    private final Map<String, PendingSend> pendingSends = new HashMap<>();
//    private final Map<String, PendingAck> pendingAcks = new HashMap<>();
    private final List<ServerHandle> servers= new ArrayList<>();
    private static final HashMap<String,ClientChannels> contacts= new HashMap<>();
    private static final String COMMANDS = "/send <contact> <message> | /read <contact> | /reload | /quit";


    record ClientChannels(ChannelState send, ChannelState receive){ }
//    private record PendingSend(String message, byte[] encrypted, byte[] ackHash,ChannelState nextState){}
//    private record PendingAck(UUID id, MessagePacket packet, ChannelState nextState){}

    static final class ServerHandle {
        final String host;
        final int port;
        private BulletinBoard stub;

        ServerHandle(String hostPort) {
            String[] parts = hostPort.trim().split(":",-1);
            if (parts.length != 2 || parts[0].isBlank()) {
                throw new IllegalArgumentException("Gebruik host:poort in SERVERS: " + hostPort);
            }
            this.host = parts[0];
            this.port = Integer.parseInt(parts[1]);
            if (port < 1 || port > 65535) {
                throw new IllegalArgumentException("Ongeldige poort in SERVERS: " + hostPort);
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

    public BBClient(String name, String serverList)  {
        this.name=name;

        for (String address: serverList.split(",",-1)) {
            ServerHandle server = new ServerHandle(address);
            servers.add(server);
        }
        int cellsPerPartition = Config.envInt("CELLCOUNT", Config.CELLS_PER_PARTITION);
        totalCells = Config.envInt("TOTAL_CELLS", Math.multiplyExact(servers.size(), cellsPerPartition));
        if (totalCells <= 0) {
            throw new IllegalArgumentException("TOTAL_CELLS moet positief zijn.");
        }
    }


    public static synchronized void addContact(String username, ClientChannels initial) {
        ChannelFiles.validateName(username);
        if (username.isBlank() || username.chars().anyMatch(Character::isWhitespace) || username.contains("=")) {
            throw new IllegalArgumentException("Gebruik een contactnaam zonder spaties of gelijkteken.");
        }
        Objects.checkIndex(initial.send().index(), Config.TOTAL_CELLS);
        Objects.checkIndex(initial.receive().index(), Config.TOTAL_CELLS);

        if (contacts.putIfAbsent(username, initial) != null) {
            throw new IllegalArgumentException("Contact bestaat al: " + username);
        }
    }

    static BulletinBoard lookup(String host, int port) throws RemoteException, NotBoundException {
        Registry registry = LocateRegistry.getRegistry(host, port);
        return (BulletinBoard) registry.lookup(BBServer2.BINDING);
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
            throw new IllegalArgumentException("Onbekend lokaal contact: " + user);
        }
        return contact;
    }


    public synchronized void send(String message, String sendToUser) throws Exception {
        ClientChannels contact = getClientChannelsUser(sendToUser);
        ChannelState sendState = contact.send();

        SecretKey secretKeySend= sendState.key();
        int indexSend= sendState.index();
        byte[] tokenSend= sendState.token();

        int partition= partitionOf(indexSend);
        ServerHandle server= servers.get(partition);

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

        System.out.println("Send message on index: "+ indexSend);
        //plaats op board en hash token & bevestiging

        try {
            boolean added = false;

            for (int attempt = 1; attempt <= 2; attempt++) {
                try {
                    BulletinBoard board = server.stub();

                    System.out.printf(
                            "[%s] ADD to=%s index=%d partition=%d%n",
                            name,
                            sendToUser,
                            indexSend,
                            partition
                    );

                    board.add(
                            indexSend,
                            encrypted,
                            Tags.fromToken(tokenSend),
                            Tags.fromToken(ackSecret)
                    );

                    added = true;
                    break;

                } catch (NoSuchObjectException e) {
                    server.invalidate();

                    if (attempt == 2) {
                        throw e;
                    }

                    System.out.println(
                            "Stale RMI stub for " + server +
                                    ", reconnecting and retrying ADD..."
                    );
                }
            }

            if (!added) {
                throw new RemoteException("ADD failed");
            }

            // Only update channel state after successful ADD.
            secretKeySend = KeyDerivation.deriveKey(secretKeySend, salt);

            sendState = new ChannelState(secretKeySend, nextIdx, nextToken);

            contacts.put(
                    sendToUser,
                    new ClientChannels(sendState, contact.receive())
            );

            System.out.printf(
                    "[%s] SEND STATE UPDATED to=%s nextIndex=%d%n",
                    name,
                    sendToUser,
                    nextIdx
            );

        } catch (RemoteException e) {
            server.invalidate();
            System.err.printf(
                    "ERROR partition=%d host=%s exception=%s message=%s%n",
                    partition,
                    server,
                    e.getClass().getName(),
                    e.getMessage()
            );
            e.printStackTrace();

        } catch (NotBoundException e) {
            server.invalidate();

        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }


        /*try{
            BulletinBoard board = server.stub();
            System.out.printf(
                    "[%s] ADD to=%s index=%d partition=%d%n",
                    name,
                    sendToUser,
                    indexSend,
                    partition
            );
            board.add(indexSend, encrypted, Tags.fromToken(tokenSend), Tags.fromToken(ackSecret));

            // NOTE: UPDATE DE VOLGENDE STATE ENKEL ALS DE ADD GELUKT IS
            // genereer nieuwe symmetrische key
            secretKeySend = KeyDerivation.deriveKey(secretKeySend, salt);

            sendState= new ChannelState(secretKeySend, nextIdx, nextToken);
            contacts.put(sendToUser, new ClientChannels(sendState, contact.receive()));

            System.out.printf(
                    "[%s] SEND STATE UPDATED to=%s nextIndex=%d%n",
                    name,
                    sendToUser,
                    nextIdx
            );
        }
        catch(RemoteException e){
            server.invalidate();
            System.out.println("ERROR partition=" + partition + " " + e.getClass().getSimpleName());
            System.err.printf(
                    "ERROR partition=%d host=%s exception=%s message=%s%n",
                    partition,
                    server,
                    e.getClass().getName(),
                    e.getMessage()
            );

            e.printStackTrace();
        }catch(NotBoundException e){
            server.invalidate();
        }catch(InterruptedException e ){
            Thread.currentThread().interrupt();
        }*/


    }

    public synchronized Optional<String> receive(String fromUser) throws Exception {
        ClientChannels contact = getClientChannelsUser(fromUser);
        ChannelState receiveState = contact.receive();

        SecretKey secretKeyReceive= receiveState.key();
        int indexReceive= receiveState.index();
        byte[] tokenReceive= receiveState.token();

        int partition= partitionOf(indexReceive);
        ServerHandle server= servers.get(partition);


        Optional<BulletinBoard.PeekedMessage> optionalU = Optional.empty();

        try {
            for (int attempt = 1; attempt <= 2; attempt++) {
                try {
                    BulletinBoard board= server.stub();
                    optionalU = Optional.ofNullable(board.get(indexReceive, tokenReceive));

                    System.out.printf(
                            "[%s] GET from=%s index=%d result=%s%n",
                            name,
                            fromUser,
                            indexReceive,
                            optionalU.isPresent() ? "MESSAGE" : "EMPTY"
                    );
                    break;
                } catch (RemoteException e) {
                    server.invalidate();

                    if (attempt == 2) {
                        throw e;
                    }

                    System.out.println("RMI connection lost to " + server + ", reconnecting and retrying GET...");
                }
            }
            /*BulletinBoard board= server.stub();
            optionalU = Optional.ofNullable(board.get(indexReceive, tokenReceive));

            System.out.printf(
                    "[%s] GET from=%s index=%d result=%s%n",
                    name,
                    fromUser,
                    indexReceive,
                    optionalU.isPresent() ? "MESSAGE" : "EMPTY"
            );*/
        }
        catch(RemoteException e){
                //server.invalidate();
                //System.out.println("ERROR partition=" + partition + " " + e.getClass().getSimpleName());
            System.err.printf(
                    "ERROR partition=%d host=%s exception=%s message=%s%n",
                    partition,
                    server,
                    e.getClass().getName(),
                    e.getMessage()
            );

            e.printStackTrace();
            return Optional.empty(); // ga uit de functie want je kan niet lezen vd server
        }

        if (optionalU.isEmpty()) {
            return Optional.empty();
        }

        BulletinBoard.PeekedMessage pkdMessage = optionalU.get();
        UUID messageId= pkdMessage.id();
        byte[] u = pkdMessage.message();

        // decrypt
        // u bestaat uit 4 delen:
        // 1: message (variabele lengte)
        // 2: nextIndex (Integer.BYTES lengte)
        // 3: nextToken (32 bytes)
        // 4: salt (32 bytes)

        byte[] combinedPlaintext =MessageCipher.decrypt(secretKeyReceive, u);
        MessagePacket messagePacket= MessagePacket.decode(combinedPlaintext);
        String message= messagePacket.message();
        int nextIdx= messagePacket.nextIndex();
        byte[] nextToken= messagePacket.nextToken();

        try {
            BulletinBoard board= server.stub();
            //check of ackSecret overeenkomt met de hash in entry -> JA: verwijderen
            if(!board.ack(indexReceive,messageId, messagePacket.ackSecret())){
                throw new IllegalStateException("Het bord heeft het opgehaalde bericht niet bevestigd.");
            }

            // NOTE: UPDATE DE VOLGENDE STATE ENKEL ALS DE ADD GELUKT IS
            secretKeyReceive = KeyDerivation.deriveKey(secretKeyReceive, messagePacket.salt());
            receiveState= new ChannelState(secretKeyReceive, nextIdx, nextToken);
            contacts.put(fromUser, new ClientChannels(contact.send(), receiveState));

            System.out.printf(
                    "[%s] RECEIVE STATE UPDATED from=%s nextIndex=%d%n",
                    name,
                    fromUser,
                    nextIdx
            );

        } catch (RemoteException e) {
            server.invalidate();
            System.out.println("ERROR partition=" + partition + " " + e.getClass().getSimpleName());
            return Optional.empty(); // geef niks terug, ookal is het wel gelezen, want het is nog niet verwijderd op de server
        }



        return Optional.of(message);

    }

    static void installConnectTimeout(int timeoutMs) throws IOException {
        if (timeoutMs <= 0) {
            throw new IllegalArgumentException("CONNECT_TIMEOUT_MS moet positief zijn.");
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

        String serverList = Config.env("SERVERS", "localhost:1099,localhost:1100,localhost:1101");
        String mode = Config.env("MODE", "auto");
        String name = Config.require("CLIENT_NAME");
        Log.info("name=%s mode=%s SERVERS=%s%s", name, mode, serverList,
                System.getenv("SERVERS") == null ? " (default: SERVERS is not set)" : "");
        installConnectTimeout(Config.envInt("CONNECT_TIMEOUT_MS", 5000));

        System.out.printf("[%s] Verbonden met het bord, modus %s%n", name, mode);

        BBClient client= new BBClient(name, serverList);
        Log.info("connected to %d servers: %s", client.servers.size(), client.servers);

        try (var files = Files.list(contactsDirectory)) {
            for (Path file : files.filter(Files::isRegularFile).sorted().toList()) {
                String filename = file.getFileName().toString();
                if (filename.endsWith(".properties")) {
                    String user = filename.substring(0, filename.length() - ".properties".length());
                    addContact(user, ChannelFiles.load(file));
                }
            }
        }

        switch(mode){
            case "manual" -> client.interactive(contactsDirectory);
            case "auto" -> client.automatic(Config.envInt("INTERVAL_MS",500));
            case "send" -> client.autoSend(Config.envInt("INTERVAL_MS",1_000));
            case "read" -> client.autoRead(Config.envInt("INTERVAL_MS",1_000));
            default -> throw new IllegalStateException("Ongekende mode: " + mode);
        }

    }

    public void poll() throws Exception {
        try{
            for (String fromUser : contactNames()) {
                readAndPrint(fromUser);
            }
        }catch(GeneralSecurityException | RemoteException | RuntimeException | NotBoundException failure){
            System.err.printf("[%s] Automatische ontvangst gestopt: %s%n", name, failure);
            Log.info("[%s] Automatische ontvangst gestopt: %s%n", name, failure);
            throw new IllegalStateException(failure);
        }
    }

    private synchronized void readAndPrint(String fromUser) throws Exception {
        Optional<String> message = receive(fromUser);
        message.ifPresent(s -> System.out.println(fromUser + " : " + s));
    }

    private void interactive(Path contactsDirectory) throws Exception {
        System.out.println("commands: /send <toUser> <message> | /read <fromUser> |  /add <contact>  | /quit");
        BufferedReader input= new BufferedReader(new InputStreamReader(System.in));

        while(true){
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
                    addContact(user, ChannelFiles.load(contactsDirectory.resolve(user + ".properties")));
                    System.out.println("Contact toegevoegd: " + user);
                } else if (!w[0].isEmpty()) {
                    System.out.println("commands: /send <message> <toUser> | /read <fromUser> | quit");
                }
            }catch (Exception e) {
                System.out.println("error: " + e);
            }
        }
    }

    private void automatic(int intervalMs) throws Exception {
        if (intervalMs <= 0) {
            throw new IllegalArgumentException("INTERVAL_MS moet positief zijn.");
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
            throw new IllegalArgumentException("INTERVALS_MS moet positief zijn.");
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
            throw new IllegalArgumentException("INTERVALS_MS moet positief zijn.");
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


