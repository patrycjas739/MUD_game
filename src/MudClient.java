import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

public class MudClient {
    private static final long PING_INTERVAL_SEC = 5L;
    private static final long SERVER_LOST_MS = 12_000L;
    private static final long RETRY_MS = 600L;
    private static final int MAX_RETRIES = 5;

    private record PendingMessage(int seq, String type, byte[] payload, long sentAtMs, int attempts) {}

    private final String nick;
    private final InetSocketAddress serverAddr;
    private final FaultySocket sock;
    private final AtomicInteger seqGen = new AtomicInteger(1);
    private final Map<Integer, PendingMessage> pending = new ConcurrentHashMap<>();
    private final Set<String> seenEventIds = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

    private volatile int lastStateVersion = -1;
    private volatile long lastPongOrMsgMs = System.currentTimeMillis();
    private volatile boolean serverLostNotified = false;
    private volatile boolean running = true;

    public MudClient(String host, int port, String nick, int dropPercent, int dupPercent) throws IOException {
        this.nick = nick;
        this.serverAddr = new InetSocketAddress(host, port);
        DatagramSocket rawSocket = new DatagramSocket();
        rawSocket.setSoTimeout(250);
        this.sock = new FaultySocket(rawSocket, dropPercent, dupPercent);
    }

    public void start() {
        Thread recvThread = Thread.ofVirtual().name("mud-recv").start(this::receiveLoop);
        scheduler.scheduleAtFixedRate(this::tickHeartbeatAndRetries, 200, 200, TimeUnit.MILLISECONDS);

        Map<String, Object> joinMsg = new LinkedHashMap<>();
        joinMsg.put("type", "JOIN");
        joinMsg.put("seq", seqGen.getAndIncrement());
        joinMsg.put("nick", nick);
        sendReliable(joinMsg);

        printHelp();
        inputLoop();

        running = false;
        scheduler.shutdownNow();
        try { recvThread.join(1000); } catch (InterruptedException ignored) {}
        sock.raw().close();
    }

    private void inputLoop() {
        try (BufferedReader br = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            String line;
            while (running && (line = br.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;

                if (!line.startsWith("/")) {
                    System.out.println("[Klient] Wpisz komendę zaczynającą się od /, np. /powiedz " + line);
                    continue;
                }

                String[] parts = line.substring(1).split("\\s+", 2);
                String cmd = parts[0].toLowerCase();
                String arg = parts.length > 1 ? parts[1] : "";

                switch (cmd) {
                    case "pomoc" -> printHelp();
                    case "rozejrzyj" -> {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("type", "LOOK");
                        m.put("seq", seqGen.getAndIncrement());
                        sendDirect(m);
                    }
                    case "idz" -> {
                        if (arg.isBlank()) {
                            System.out.println("[Klient] Użycie: /idz <polnoc|poludnie|wschod|zachod>");
                            continue;
                        }
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("type", "MOVE");
                        m.put("seq", seqGen.getAndIncrement());
                        m.put("dir", arg.trim());
                        sendReliable(m);
                    }
                    case "powiedz" -> {
                        if (arg.isBlank()) {
                            System.out.println("[Klient] Użycie: /powiedz <treść>");
                            continue;
                        }
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("type", "SAY");
                        m.put("seq", seqGen.getAndIncrement());
                        m.put("text", arg);
                        sendReliable(m);
                    }
                    case "wyjdz" -> {
                        Map<String, Object> m = new LinkedHashMap<>();
                        m.put("type", "LEAVE");
                        m.put("seq", seqGen.getAndIncrement());
                        sendReliable(m);
                        Thread.sleep(400);
                        running = false;
                    }
                    default -> System.out.println("[Klient] Nieznana komenda '/" + cmd + "'. Wpisz /pomoc.");
                }
            }
        } catch (Exception e) {
            if (running) System.err.println("[Klient] Błąd wejścia: " + e.getMessage());
        }
    }

    private void receiveLoop() {
        byte[] buf = new byte[Protocol.MAX_PAYLOAD_BYTES];
        while (running) {
            try {
                DatagramPacket pkt = new DatagramPacket(buf, buf.length);
                sock.receive(pkt);
                lastPongOrMsgMs = System.currentTimeMillis();
                if (serverLostNotified) {
                    serverLostNotified = false;
                    System.out.println("\n[Sieć] Połączenie z serwerem przywrócone.");
                }

                Map<String, Object> msg = Protocol.decode(pkt.getData(), pkt.getOffset(), pkt.getLength());
                handleServerMessage(msg);
            } catch (java.net.SocketTimeoutException ignored) {
            } catch (Exception e) {
                if (running) System.out.println("\n[Błąd odbioru] " + e.getMessage());
            }
        }
    }

    private void handleServerMessage(Map<String, Object> msg) {
        String type = Protocol.getString(msg, "type");
        switch (type) {
            case "ACK" -> {
                Integer ack = Protocol.getInt(msg, "ack");
                if (ack != null) pending.remove(ack);
            }
            case "PONG" -> { /* heartbeat potwierdzony */ }
            case "STATE" -> {
                Integer ver = Protocol.getInt(msg, "stateVersion");
                if (ver != null && ver <= lastStateVersion) {
                    return; // odrzucamy starszy lub duplikowany stan lokacji
                }
                if (ver != null) lastStateVersion = ver;

                String name = Protocol.getString(msg, "name");
                String desc = Protocol.getString(msg, "description");
                Map<String, String> exits = Protocol.getStringMap(msg, "exits");
                List<String> players = Protocol.getStringList(msg, "players");

                System.out.println("\n=== " + name + " ===");
                System.out.println(desc);
                System.out.println("Wyjścia: " + String.join(", ", exits.keySet()));
                System.out.println("Gracze tutaj: " + (players.isEmpty() ? "(brak)" : String.join(", ", players)));
            }
            case "CHAT" -> {
                String eventId = Protocol.getString(msg, "eventId");
                if (eventId != null && !seenEventIds.add(eventId)) return;
                String from = Protocol.getString(msg, "from");
                String text = Protocol.getString(msg, "text");
                System.out.println("\n[" + from + " mówi]: " + text);
            }
            case "EVENT" -> {
                String eventId = Protocol.getString(msg, "eventId");
                if (eventId != null && !seenEventIds.add(eventId)) return;
                System.out.println("\n* " + Protocol.getString(msg, "text"));
            }
            case "ERR" -> {
                Integer ack = Protocol.getInt(msg, "ack");
                if (ack != null) pending.remove(ack);
                System.out.println("\n[Błąd serwera]: " + Protocol.getString(msg, "message"));
            }
            default -> System.out.println("\n[Serwer] Nieznany typ: " + type);
        }
    }

    private long lastPingSentMs = 0L;

    private void tickHeartbeatAndRetries() {
        if (!running) return;
        long now = System.currentTimeMillis();

        // Co 5 s wysyłamy PING
        if (now - lastPingSentMs >= PING_INTERVAL_SEC * 1000L) {
            lastPingSentMs = now;
            Map<String, Object> ping = new LinkedHashMap<>();
            ping.put("type", "PING");
            ping.put("seq", seqGen.getAndIncrement());
            sendDirect(ping);
        }

        // Brak odpowiedzi przez ustalony czas -> informacja o utracie serwera
        if (now - lastPongOrMsgMs > SERVER_LOST_MS && !serverLostNotified) {
            serverLostNotified = true;
            System.out.println("\n[Uwaga] Utracono kontakt z serwerem (brak odpowiedzi powyżej " + (SERVER_LOST_MS / 1000) + " s)!");
        }

        // Retransmisja niepotwierdzonych wiadomości niezawodnych
        for (PendingMessage pm : pending.values()) {
            if (now - pm.sentAtMs >= RETRY_MS) {
                if (pm.attempts >= MAX_RETRIES) {
                    pending.remove(pm.seq);
                    System.out.println("\n[Sieć] Nie udało się dostarczyć " + pm.type + " (seq=" + pm.seq + ") po " + MAX_RETRIES + " próbach.");
                } else {
                    try {
                        sock.send(pm.payload, serverAddr);
                        pending.put(pm.seq, new PendingMessage(pm.seq, pm.type, pm.payload, now, pm.attempts + 1));
                    } catch (IOException ignored) {}
                }
            }
        }
    }

    private void sendReliable(Map<String, Object> msg) {
        int seq = Protocol.getInt(msg, "seq");
        String type = Protocol.getString(msg, "type");
        try {
            byte[] data = Protocol.encode(msg);
            long now = System.currentTimeMillis();
            pending.put(seq, new PendingMessage(seq, type, data, now, 1));
            sock.send(data, serverAddr);
        } catch (Exception e) {
            System.out.println("[Błąd wysyłania] " + e.getMessage());
        }
    }

    private void sendDirect(Map<String, Object> msg) {
        try {
            byte[] data = Protocol.encode(msg);
            sock.send(data, serverAddr);
        } catch (Exception e) {
            System.out.println("[Błąd wysyłania] " + e.getMessage());
        }
    }

    private void printHelp() {
        System.out.println("""
                Dostępne komendy:
                  /idz <kierunek>  - przejście (polnoc, poludnie, wschod, zachod)
                  /rozejrzyj       - opis lokacji, wyjścia i gracze
                  /powiedz <tekst> - wiadomość do graczy w tej samej lokacji
                  /pomoc           - lista komend
                  /wyjdz           - opuszczenie gry
                """);
    }
}