import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetSocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class MudClient {
    private static final String DEFAULT_HOST = "localhost";
    private static final int DEFAULT_PORT = 4445;
    private static final int MAX_PAYLOAD_BYTES = 1200;

    private static final long PING_INTERVAL_MS = 5_000L;
    private static final long SERVER_LOST_TIMEOUT_MS = 12_000L;
    private static final long RETRY_INTERVAL_MS = 600L;
    private static final int MAX_RETRIES = 5;

    private static final String RESET = "\u001B[0m";
    private static final String CYAN = "\u001B[36m";
    private static final String GREEN = "\u001B[32m";
    private static final String YELLOW = "\u001B[33m";
    private static final String RED = "\u001B[31m";
    private static final String BOLD = "\u001B[1m";

    private record PendingCmd(int seq, String type, String json, long lastSentMs, int attempts) {}

    private final String host;
    private final int port;
    private final String nick;
    private final int dropPercent;
    private final int dupPercent;

    private final AtomicInteger seqCounter = new AtomicInteger(1);
    private final Map<Integer, PendingCmd> pendingBySeq = new ConcurrentHashMap<>();
    private final Set<String> seenEvents = ConcurrentHashMap.newKeySet();
    private final Random random = new Random();

    private volatile int lastStateVersion = -1;
    private volatile long lastServerResponseMs = System.currentTimeMillis();
    private volatile long lastPingSentMs = 0L;
    private volatile boolean serverLostReported = false;
    private volatile boolean joined = false;
    private volatile boolean running = true;

    public MudClient(String host, int port, String nick, int dropPercent, int dupPercent) {
        this.host = host;
        this.port = port;
        this.nick = nick;
        this.dropPercent = Math.max(0, Math.min(100, dropPercent));
        this.dupPercent = Math.max(0, Math.min(100, dupPercent));
    }

    public void start() throws Exception {
        InetSocketAddress serverAddr = new InetSocketAddress(host, port);

        try (DatagramSocket socket = new DatagramSocket()) {
            socket.setSoTimeout(200);

            // Wątek 1: odbiór datagramów z serwera
            Thread receiverThread = Thread.ofVirtual().name("mud-receiver").start(() -> receiveLoop(socket));

            // Wątek 2: wysyłanie okresowe (PING + retransmisje komend krytycznych)
            ScheduledExecutorService senderScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
                Thread t = new Thread(r, "mud-sender");
                t.setDaemon(true);
                return t;
            });
            senderScheduler.scheduleAtFixedRate(
                    () -> senderTick(socket, serverAddr),
                    0,
                    150,
                    TimeUnit.MILLISECONDS
            );

            printBanner();
            sendJoin(socket, serverAddr);
            printHelp();

            // Wątek główny: odczyt komend z konsoli (TUI prompt)
            consoleLoop(socket, serverAddr);

            running = false;
            senderScheduler.shutdownNow();
            receiverThread.join(1000);
        }
    }

    private void sendJoin(DatagramSocket socket, InetSocketAddress target) {
        int seq = seqCounter.getAndIncrement();
        String json = "{\"type\":\"JOIN\",\"seq\":" + seq + ",\"nick\":\"" + escapeJson(nick) + "\"}";
        sendReliable(socket, target, seq, "JOIN", json);
    }

    private void consoleLoop(DatagramSocket socket, InetSocketAddress target) {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8))) {
            while (running) {
                printPrompt();
                String line = reader.readLine();
                if (line == null) {
                    handleLeaveCmd(socket, target);
                    break;
                }
                String trimmed = line.trim();
                if (trimmed.isEmpty()) {
                    continue;
                }

                if (!trimmed.startsWith("/")) {
                    tuiPrintln(YELLOW + "Wpisz komendę zaczynającą się od '/', np. /powiedz " + trimmed + RESET);
                    continue;
                }

                String withoutSlash = trimmed.substring(1).trim();
                String[] parts = withoutSlash.split("\\s+", 2);
                String cmd = parts[0].toLowerCase();
                String arg = parts.length > 1 ? parts[1].trim() : "";

                switch (cmd) {
                    case "pomoc" -> printHelp();
                    case "rozejrzyj" -> {
                        int seq = seqCounter.getAndIncrement();
                        String json = "{\"type\":\"LOOK\",\"seq\":" + seq + "}";
                        sendDatagram(socket, target, json);
                    }
                    case "idz" -> {
                        if (arg.isEmpty()) {
                            tuiPrintln(RED + "Użycie: /idz <polnoc|poludnie|wschod|zachod>" + RESET);
                            continue;
                        }
                        int seq = seqCounter.getAndIncrement();
                        String json = "{\"type\":\"MOVE\",\"seq\":" + seq + ",\"dir\":\"" + escapeJson(arg.toLowerCase()) + "\"}";
                        sendReliable(socket, target, seq, "MOVE", json);
                    }
                    case "powiedz" -> {
                        if (arg.isEmpty()) {
                            tuiPrintln(RED + "Użycie: /powiedz <treść>" + RESET);
                            continue;
                        }
                        int seq = seqCounter.getAndIncrement();
                        String json = "{\"type\":\"SAY\",\"seq\":" + seq + ",\"text\":\"" + escapeJson(arg) + "\"}";
                        sendReliable(socket, target, seq, "SAY", json);
                    }
                    case "wyjdz" -> {
                        handleLeaveCmd(socket, target);
                        Thread.sleep(350);
                        running = false;
                    }
                    default -> tuiPrintln(RED + "Nieznana komenda '/" + cmd + "'. Wpisz /pomoc." + RESET);
                }
            }
        } catch (Exception e) {
            if (running) {
                tuiPrintln(RED + "Błąd odczytu z konsoli: " + e.getMessage() + RESET);
            }
        }
    }

    private void handleLeaveCmd(DatagramSocket socket, InetSocketAddress target) {
        int seq = seqCounter.getAndIncrement();
        String json = "{\"type\":\"LEAVE\",\"seq\":" + seq + "}";
        sendReliable(socket, target, seq, "LEAVE", json);
    }

    private void receiveLoop(DatagramSocket socket) {
        byte[] buf = new byte[MAX_PAYLOAD_BYTES];
        while (running) {
            DatagramPacket packet = new DatagramPacket(buf, buf.length);
            try {
                socket.receive(packet);
            } catch (SocketTimeoutException e) {
                continue;
            } catch (IOException e) {
                if (running) {
                    tuiPrintln(RED + "Błąd odbioru UDP: " + e.getMessage() + RESET);
                }
                continue;
            }

            if (packet.getLength() > MAX_PAYLOAD_BYTES) {
                tuiPrintln(RED + "[UDP] Odebrano datagram przekraczający " + MAX_PAYLOAD_BYTES + " bajtów." + RESET);
                continue;
            }

            lastServerResponseMs = System.currentTimeMillis();
            if (serverLostReported) {
                serverLostReported = false;
                tuiPrintln(GREEN + "[Sieć] Powróciła odpowiedź od serwera." + RESET);
            }

            String raw = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8).trim();
            handleServerJson(raw);
        }
    }

    private void handleServerJson(String raw) {
        if (!raw.startsWith("{") || !raw.endsWith("}")) {
            tuiPrintln(RED + "[Serwer] Niepoprawny JSON: " + raw + RESET);
            return;
        }

        String type = extractString(raw, "type", "");
        switch (type) {
            case "ACK" -> {
                Integer ack = extractInt(raw, "ack");
                if (ack != null) {
                    pendingBySeq.remove(ack);
                }
            }
            case "PONG" -> {
                // Heartbeat potwierdzony; czas ostatniej odpowiedzi już zaktualizowany
            }
            case "OK" -> {
                Integer ack = extractInt(raw, "ack");
                if (ack != null) {
                    pendingBySeq.remove(ack);
                }
                joined = true;
                String msg = extractString(raw, "message", "Połączono.");
                tuiPrintln(GREEN + BOLD + msg + RESET);
                renderEmbeddedStateIfNewer(raw);
            }
            case "STATE" -> renderStateIfNewer(raw);
            case "CHAT" -> {
                String eventId = extractString(raw, "eventId", null);
                if (eventId != null && !seenEvents.add(eventId)) {
                    return; // deduplikacja powtórzonej wiadomości czatu
                }
                String from = extractString(raw, "from", "?");
                String text = extractString(raw, "text", "");
                tuiPrintln(CYAN + "[" + from + "]: " + RESET + text);
            }
            case "EVENT" -> {
                String eventId = extractString(raw, "eventId", null);
                if (eventId != null && !seenEvents.add(eventId)) {
                    return; // deduplikacja powtórzonego zdarzenia
                }
                String text = extractString(raw, "text", "");
                tuiPrintln(YELLOW + "* " + text + RESET);
            }
            case "ERR" -> {
                Integer ack = extractInt(raw, "ack");
                if (ack != null) {
                    pendingBySeq.remove(ack);
                }
                String errMsg = extractString(raw, "message", "Nieznany błąd");
                tuiPrintln(RED + "[Błąd serwera]: " + errMsg + RESET);
            }
            default -> tuiPrintln(YELLOW + "[Serwer] " + raw + RESET);
        }
    }

    private void renderEmbeddedStateIfNewer(String okJson) {
        int stateIdx = okJson.indexOf("\"state\"");
        if (stateIdx < 0) {
            return;
        }
        int braceStart = okJson.indexOf('{', stateIdx);
        if (braceStart < 0) {
            return;
        }
        String sub = okJson.substring(braceStart);
        renderStateIfNewer(sub);
    }

    private void renderStateIfNewer(String stateJson) {
        Integer ver = extractInt(stateJson, "stateVersion");
        if (ver != null) {
            if (ver <= lastStateVersion) {
                return; // odrzucamy starszy lub identyczny stan lokacji
            }
            lastStateVersion = ver;
        }

        String name = extractString(stateJson, "name", "Nieznana lokacja");
        String desc = extractString(stateJson, "description", "");
        List<String> exits = extractExitsKeys(stateJson);
        List<String> players = extractStringArray(stateJson, "players");

        StringBuilder sb = new StringBuilder();
        sb.append("\n").append(BOLD).append(CYAN).append("=== ").append(name).append(" ===").append(RESET).append("\n");
        sb.append(desc).append("\n");
        sb.append(BOLD).append("Wyjścia: ").append(RESET)
                .append(exits.isEmpty() ? "brak" : String.join(", ", exits)).append("\n");
        sb.append(BOLD).append("Gracze w lokacji: ").append(RESET)
                .append(players.isEmpty() ? "brak" : String.join(", ", players));
        tuiPrintln(sb.toString());
    }

    private void senderTick(DatagramSocket socket, InetSocketAddress target) {
        if (!running) {
            return;
        }
        long now = System.currentTimeMillis();

        // 1. Heartbeat PING co 5 sekund
        if (now - lastPingSentMs >= PING_INTERVAL_MS) {
            lastPingSentMs = now;
            int seq = seqCounter.getAndIncrement();
            String pingJson = "{\"type\":\"PING\",\"seq\":" + seq + "}";
            sendDatagram(socket, target, pingJson);
        }

        // 2. Informacja o utracie serwera przy braku odpowiedzi przez ustalony czas
        if (now - lastServerResponseMs >= SERVER_LOST_TIMEOUT_MS && !serverLostReported) {
            serverLostReported = true;
            tuiPrintln(RED + BOLD + "[UWAGA] Utracono połączenie z serwerem (brak odpowiedzi od ponad "
                    + (SERVER_LOST_TIMEOUT_MS / 1000) + " s)!" + RESET);
        }

        // 3. Retransmisja niepotwierdzonych komend krytycznych (JOIN, LEAVE, MOVE, SAY)
        for (Map.Entry<Integer, PendingCmd> entry : pendingBySeq.entrySet()) {
            PendingCmd cmd = entry.getValue();
            if (now - cmd.lastSentMs >= RETRY_INTERVAL_MS) {
                if (cmd.attempts >= MAX_RETRIES) {
                    pendingBySeq.remove(cmd.seq);
                    tuiPrintln(RED + "[Sieć] Brak ACK dla " + cmd.type + " (seq=" + cmd.seq
                            + ") po " + MAX_RETRIES + " próbach." + RESET);
                } else {
                    PendingCmd next = new PendingCmd(cmd.seq, cmd.type, cmd.json, now, cmd.attempts + 1);
                    pendingBySeq.put(cmd.seq, next);
                    sendDatagram(socket, target, cmd.json);
                }
            }
        }
    }

    private void sendReliable(DatagramSocket socket, InetSocketAddress target, int seq, String type, String json) {
        long now = System.currentTimeMillis();
        pendingBySeq.put(seq, new PendingCmd(seq, type, json, now, 1));
        sendDatagram(socket, target, json);
    }

    private void sendDatagram(DatagramSocket socket, InetSocketAddress target, String json) {
        byte[] data = json.getBytes(StandardCharsets.UTF_8);
        if (data.length > MAX_PAYLOAD_BYTES) {
            tuiPrintln(RED + "[Klient] Wiadomość przekracza limit " + MAX_PAYLOAD_BYTES + " bajtów ("
                    + data.length + " B) – nie wysłano." + RESET);
            return;
        }
        if (shouldSimulate(dropPercent)) {
            return; // symulowana strata datagramu wychodzącego
        }
        int copies = shouldSimulate(dupPercent) ? 2 : 1;
        for (int i = 0; i < copies; i++) {
            try {
                socket.send(new DatagramPacket(data, data.length, target));
            } catch (IOException e) {
                if (running) {
                    tuiPrintln(RED + "[Błąd wysyłania]: " + e.getMessage() + RESET);
                }
            }
        }
    }

    private boolean shouldSimulate(int percent) {
        return percent > 0 && random.nextInt(100) < percent;
    }

    private synchronized void tuiPrintln(String msg) {
        System.out.print("\r\u001B[2K");
        System.out.println(msg);
        printPrompt();
    }

    private void printPrompt() {
        String tag = joined ? nick : nick + "?";
        System.out.print(BOLD + GREEN + "[" + tag + "] > " + RESET);
        System.out.flush();
    }

    private void printBanner() {
        System.out.println(BOLD + CYAN + "=== MUD UDP CLIENT ===" + RESET);
        System.out.println("Serwer: " + host + ":" + port + " | Nick: " + nick
                + " | drop=" + dropPercent + "% dup=" + dupPercent + "%");
    }

    private void printHelp() {
        tuiPrintln(BOLD + "Komendy klienta:" + RESET + "\n"
                + "  /idz <kierunek>  - przejście (polnoc, poludnie, wschod, zachod)\n"
                + "  /rozejrzyj       - opis lokacji, wyjścia i gracze\n"
                + "  /powiedz <tekst> - czat w bieżącej lokacji\n"
                + "  /pomoc           - pomoc\n"
                + "  /wyjdz           - wyjście z gry");
    }

    private static String extractString(String json, String field, String fallback) {
        Matcher m = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*\"((?:\\\\.|[^\"\\\\])*)\"").matcher(json);
        return m.find() ? unescapeJson(m.group(1)) : fallback;
    }

    private static Integer extractInt(String json, String field) {
        Matcher m = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*(-?\\d+)").matcher(json);
        if (!m.find()) {
            return null;
        }
        try {
            return Integer.parseInt(m.group(1));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static List<String> extractExitsKeys(String json) {
        Matcher block = Pattern.compile("\"exits\"\\s*:\\s*\\{([^}]*)\\}").matcher(json);
        if (!block.find()) {
            return List.of();
        }
        List<String> keys = new ArrayList<>();
        Matcher entry = Pattern.compile("\"([^\"]+)\"\\s*:").matcher(block.group(1));
        while (entry.find()) {
            keys.add(unescapeJson(entry.group(1)));
        }
        return keys;
    }

    private static List<String> extractStringArray(String json, String field) {
        Matcher block = Pattern.compile("\"" + Pattern.quote(field) + "\"\\s*:\\s*\\[([^\\]]*)\\]").matcher(json);
        if (!block.find()) {
            return List.of();
        }
        List<String> items = new ArrayList<>();
        Matcher item = Pattern.compile("\"((?:\\\\.|[^\"\\\\])*)\"").matcher(block.group(1));
        while (item.find()) {
            items.add(unescapeJson(item.group(1)));
        }
        return items;
    }

    private static String escapeJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
    }

    private static String unescapeJson(String s) {
        return s.replace("\\\"", "\"")
                .replace("\\\\", "\\")
                .replace("\\n", "\n")
                .replace("\\r", "\r")
                .replace("\\t", "\t");
    }

    public static void main(String[] args) throws Exception {
        String host = DEFAULT_HOST;
        int port = DEFAULT_PORT;
        String nick = "Gracz" + (System.currentTimeMillis() % 1000);
        int drop = 0;
        int dup = 0;

        for (int i = 0; i < args.length; i++) {
            switch (args[i]) {
                case "--host" -> { if (i + 1 < args.length) host = args[++i]; }
                case "--port" -> { if (i + 1 < args.length) port = Integer.parseInt(args[++i]); }
                case "--nick" -> { if (i + 1 < args.length) nick = args[++i]; }
                case "--drop" -> { if (i + 1 < args.length) drop = Integer.parseInt(args[++i]); }
                case "--dup" -> { if (i + 1 < args.length) dup = Integer.parseInt(args[++i]); }
                default -> {
                    if (args[i].startsWith("--host=")) host = args[i].substring("--host=".length());
                    else if (args[i].startsWith("--port=")) port = Integer.parseInt(args[i].substring("--port=".length()));
                    else if (args[i].startsWith("--nick=")) nick = args[i].substring("--nick=".length());
                    else if (args[i].startsWith("--drop=")) drop = Integer.parseInt(args[i].substring("--drop=".length()));
                    else if (args[i].startsWith("--dup=")) dup = Integer.parseInt(args[++i].substring("--dup=".length()));
                }
            }
        }

        new MudClient(host, port, nick, drop, dup).start();
    }
}