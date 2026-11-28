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
import java.rmi.NotBoundException;
import java.rmi.RemoteException;
import java.rmi.registry.LocateRegistry;
import java.rmi.registry.Registry;
import java.rmi.server.RMISocketFactory;
import java.security.*;
import java.util.*;

import static java.lang.System.console;

public class BBClient {
    private String name;
    private final int tokenLength= 32;
    private final int saltLength=32;

    private final List<ServerHandle> servers= new ArrayList<>();

    private final HashMap<String,ClientChannels> contacts= new HashMap<>();
    private final int totalCells;


    record ClientChannels(ChannelState send, ChannelState receive){ }
    static final class ServerHandle {
        final String host;
        final int port;
        private BulletinBoard stub;

        ServerHandle(String hostPort) throws Exception {
            String[] parts = hostPort.trim().split(":");
            this.host = parts[0];
            this.port = Integer.parseInt(parts[1]);
            /*Registry registry = LocateRegistry.getRegistry(host, port);
            this.stub = (BulletinBoard) registry.lookup(BBServer.BINDING);*/
            stub();
        }

        BulletinBoard stub() throws Exception {
            if (stub == null) {
                Log.info("LOOKUP registry=%s:%d", host, port);
                Registry registry = LocateRegistry.getRegistry(host, port);
                stub = (BulletinBoard) registry.lookup(BBServer.BINDING);
            }
            return stub;
        }

        void invalidateStub() {
            stub = null;
        }


        @Override
        public String toString() {
            return host + ":" + port;
        }
    }

    public BBClient(String serverList) throws Exception {
        int cellsPerPartition=0;

        for (String address: serverList.split(",")) {
            ServerHandle server = new ServerHandle(address);
            int localCells = server.stub().getCellCount();
            //laatste check of evenveel cells als partitie ervoor
            if (localCells <= 0 || (!servers.isEmpty() && localCells != cellsPerPartition)) {
                throw new IllegalStateException("Alle partities moeten evenveel cellen hebben en minstens één cel.");
            }
            cellsPerPartition = localCells;
            servers.add(server);
        }
        this.totalCells = cellsPerPartition * servers.size();
    }

    public synchronized void addContact(String username, ClientChannels initial) {
        if (username.isBlank() || username.chars().anyMatch(Character::isWhitespace) || username.contains("=")) {
            throw new IllegalArgumentException("Gebruik een contactnaam zonder spaties of gelijkteken.");
        }
        Objects.checkIndex(initial.send().index(), totalCells);
        Objects.checkIndex(initial.receive().index(), totalCells);

        if (contacts.putIfAbsent(username, initial) != null) {
            throw new IllegalArgumentException("Contact bestaat al: " + username);
        }
    }


    private void write(String message){
        System.out.println(name+ ": "+ message);
    }

    int partitionOf(int cell) { // TODO: check of correct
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

        ServerHandle server= servers.get(partitionOf(indexSend));
        BulletinBoard board = server.stub();

        SecureRandom random = new SecureRandom();

        // genereer random volgende index
        int nextIdx = random.nextInt(totalCells);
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

        //plaats op board en hash token & bevestiging
        try{
            board.add(indexSend, encrypted, Tags.fromToken(tokenSend), Tags.fromToken(ackSecret));
        }
        catch(Exception e){
            server.invalidateStub();
            throw e;
            //TODO: vindt een oplossing voor reconnect,
            // als je gewoon reconnect doet, en de server is nog niet terug herstart, dan failt je reconnect en heb je ook weer een fail
            // dus voorlopig invalidate stub en throw e
            // moet nog opl vinden voor reconnect zodat je toch nog kan adden
            /*board = server.reconnect();
            board.add(indexSend, encrypted, Tags.fromToken(tokenSend), Tags.fromToken(ackSecret));*/
        }

        // genereer nieuwe symmetrische key
        secretKeySend = KeyDerivation.deriveKey(secretKeySend, salt);

        sendState= new ChannelState(secretKeySend, nextIdx, nextToken);
        contacts.put(sendToUser, new ClientChannels(sendState, contact.receive()));

        write(message);

    }

    public synchronized Optional<String> receive(String fromUser) throws Exception {
        ClientChannels contact = getClientChannelsUser(fromUser);
        ChannelState receiveState = contact.receive();

        SecretKey secretKeyReceive= receiveState.key();
        int indexReceive= receiveState.index();
        byte[] tokenReceive= receiveState.token();
        ServerHandle server= servers.get(partitionOf(indexReceive));
        BulletinBoard board = server.stub();

        Optional<BulletinBoard.PeekedMessage> optionalU;

        try {
            optionalU = Optional.ofNullable(board.get(indexReceive, tokenReceive));
        }catch(Exception e){
            server.invalidateStub();
            throw e;
            // TODO
            /*board= server.reconnect();
            optionalU = Optional.ofNullable(board.get(indexReceive, tokenReceive));*/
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


        //check of ackSecret overeenkomt met de hash in entry -> JA: verwijderen
        if(!board.ack(indexReceive,messageId, messagePacket.ackSecret())){
            throw new IllegalStateException("Het bord heeft het opgehaalde bericht niet bevestigd.");
        }

        secretKeyReceive = KeyDerivation.deriveKey(secretKeyReceive, messagePacket.salt());
        receiveState= new ChannelState(secretKeyReceive, nextIdx, nextToken);
        contacts.put(fromUser, new ClientChannels(contact.send(), receiveState));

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
        String serverList = Config.env("SERVERS", "localhost:1099,localhost:1100,localhost:1101");
        String mode = Config.env("MODE", "auto");
        Log.info("mode=%s SERVERS=%s%s", mode, serverList,
                System.getenv("SERVERS") == null ? " (default: SERVERS is not set)" : "");
        installConnectTimeout(Config.envInt("CONNECT_TIMEOUT_MS", 5000));

/*
        System.out.printf("[%s] Verbonden met het bord, modus %s%n", name, mode);
*/

        BBClient client= new BBClient(serverList);
        Log.info("connected to %d servers: %s", client.servers.size(), client.servers);

        switch(mode){
            case "manual" -> client.interactive();
            case "auto" -> client.automatic(Config.envInt("INTERVAL_MS",500));
            default -> throw new IllegalStateException("Ongekende mode: " + mode);
        }

    }

    public void poll() throws Exception {
        try{
            for (String fromUser : contactNames()) {
                readAndPrint(fromUser);
            }
        }catch(GeneralSecurityException | RemoteException | RuntimeException failure){
            System.err.printf("[%s] Automatische ontvangst gestopt: %s%n", name, failure);
            throw new IllegalStateException(failure);
        }
    }

    private synchronized void readAndPrint(String fromUser) throws Exception {
        Optional<String> message = receive(fromUser);
        message.ifPresent(s -> System.out.println(fromUser + " : " + s));
    }

    private void interactive() throws Exception {
        System.out.println("commands: /send <message> <toUser> | /read <fromUser> | quit");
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
                if (w[0].equals("/read") && w.length == 2) {
                    poll();
                } else if(w[0].equals("/send") && w.length == 3) {
                    send(w[1], w[2]);
                } else if (!w[0].isEmpty()) {
                    System.out.println("commands: /send <message> <toUser> | /read <fromUser> | quit");
                }
            }catch (Exception e) {
                System.out.println("error: " + e);
            }
        }
    }

    private void automatic(int intervalMs) throws Exception {

        int idxReceiver= 0;
        long number=0;

        while(true){
            List<String> recipients = contactNames();
            if(!recipients.isEmpty()){
                String receiverUser= recipients.get(idxReceiver);
                send("Automatisch bericht "+ number + " van " + name, receiverUser);
                poll();
                idxReceiver= (idxReceiver+1)% recipients.size();

                Thread.sleep(intervalMs);
            }

        }
    }


    private synchronized List<String> contactNames() {
        return List.copyOf(contacts.keySet());
    }


}


