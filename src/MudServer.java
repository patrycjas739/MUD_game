import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.SocketAddress;
import java.net.SocketTimeoutException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class MudServer {
    private static final int DEFAULT_PORT = 4445;
    private static final int MAX_PAYLOAD_BYTES = 1200;
    private static final long TIMEOUT_MS = 15_000L;
    private static final Path WORLD_PATH = Path.of("data", "world.json");

    static class Room {
        final String id;
        final String name;
        final String description;
        final Map<String, String> exits = new LinkedHashMap<>();

        Room(String id, String name, String description) {
            this.id = id;
            this.name = name;
            this.description = description;
        }
    }

    static class Player {
        final SocketAddress address;
        final String nick;
        String roomId;
        long lastSeenMs;
        int lastSeq = -1;
        List<String> lastResponses = List.of();

        Player(SocketAddress address, String nick, String startRoomId, long now) {
            this.address = address;
            this.nick = nick;
            this.roomId = startRoomId;
            this.lastSeenMs = now;
        }
    }

    private record CachedAddrResponse(int seq, List<String> responses) {}

    private String startRoomId = "rynek";
    private final Map<String, Room> rooms = new LinkedHashMap<>();
    private final Map<SocketAddress, Player> playersByAddr = new ConcurrentHashMap<>();
    private final Map<SocketAddress, CachedAddrResponse> preJoinCache = new ConcurrentHashMap<>();
    private final Set<String> activeNicks = ConcurrentHashMap.newKeySet();
    private final AtomicInteger stateVersionCounter = new AtomicInteger(1);
    private final AtomicLong eventIdCounter = new AtomicLong(1);
    private final Random random = new Random();

    private final int dropPercent;
    private final int dupPercent;

    public MudServer(int dropPercent, int dupPercent) throws IOException {
        this.dropPercent = Math.max(0, Math.min(100, dropPercent));
        this.dupPercent = Math.max(0, Math.min(100, dupPercent));
        loadWorldFromJson(WORLD_PATH);
    }

    private void loadWorldFromJson(Path path) throws IOException {
        String json = Files.readString(path, StandardCharsets.UTF_8);

        Matcher startMatcher = Pattern.compile("\"start\"\\s*:\\s*\"([^\"]+)\"").matcher(json);
        if (startMatcher.find()) {
            startRoomId = unescapeJson(startMatcher.group(1));
        }

        int roomsIdx = json.indexOf("\"rooms\"");
        if (roomsIdx < 0) {
            throw new IOException("Brak sekcji 'rooms' w " + path);
        }

        Matcher roomBlockMatcher = Pattern.compile("\"([a-zA-Z0-9_]+)\"\\s*:\\s*\\{([^{}]*(?:\\{[^{}]*\\}[^{}]*)*)\\}")
                .matcher(json.substring(roomsIdx));

        while (roomBlockMatcher.find()) {
            String roomId = roomBlockMatcher.group(1);
            if ("exits".equals(roomId)) {
                continue;
            }
            String body = roomBlockMatcher.group(2);
            String name = extractStringField(body, "name", roomId);
            String desc = extractStringField(body, "description", "");
            Room room = new Room(roomId, name, desc);

            Matcher exitsBlock = Pattern.compile("\"exits\"\\s*:\\s*\\{([^{}]*)\\}").matcher(body);
            if (exitsBlock.find()) {
                Matcher exitPair = Pattern.compile("\"([^\"]+)\"\\s*:\\s*\"([^\"]+)\"").matcher(exitsBlock.group(1));
                while (exitPair.find()) {
                    room.exits.put(
                            unescapeJson(exitPair.group(1)).toLowerCase(Locale.ROOT),
                            unescapeJson(exitPair.group(2))
                    );
                }
            }
            rooms.put(room.id, room);
        }

        if (rooms.isEmpty()) {
            throw new IOException("Nie udało się wczytać żadnych lokacji z " + path);
        }
        if (!rooms.containsKey(startRoomId)) {
            startRoomId = rooms.keySet().iterator().next();
        }
    }

    private String extractStringField(String body, String field, String fallback) {
        Matcher m = Pattern.compile("\"" + field + "\"\\s*:\\s*\"((?:\\\\.|[^\"\\\\])*)\"").matcher(body);
        return m.find() ? unescapeJson(m.group(1)) : fallback;
    }

    private Integer extractIntField(String json, String field) {
        Matcher m = Pattern.compile("\"" + field + "\"\\s*:\\s*(-?\\d+)").matcher(json);
        if (!m.find()) {
            return null;
        }
        try {
            return Integer.parseInt(m.group(1));
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private String escapeJson(String s) {
        if (s == null) return "";
        return s.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r")
                .replace("\t", "\\t");
    }

    private String unescapeJson(String s) {
        return s.replace("\\\"", "\"")
                .replace("\\\\", "\\")
                .replace("\\n", "\n")
                .replace("\\r", "\r")
                .replace("\\t", "\t");
    }

    public void start(int port) throws Exception {
        try (DatagramSocket socket = new DatagramSocket(port)) {
            socket.setSoTimeout(1000);
            System.out.println("MUD UDP Server (JSON) działa na porcie " + port
                    + " | lokacje: " + rooms.keySet()
                    + " | start: " + startRoomId
                    + " | drop=" + dropPercent + "% dup=" + dupPercent + "%");

            byte[] buf = new byte[MAX_PAYLOAD_BYTES];
            while (true) {
                cleanupInactivePlayers(socket, System.currentTimeMillis());

                DatagramPacket packet = new DatagramPacket(buf, buf.length);
                try {
                    socket.receive(packet);
                } catch (SocketTimeoutException e) {
                    continue;
                }

                if (packet.getLength() > MAX_PAYLOAD_BYTES) {
                    sendJson(socket, errJson(0, "Przekroczono limit 1200 bajtów"), packet.getSocketAddress());
                    continue;
                }

                if (shouldSimulate(dropPercent)) {
                    System.out.println("[SIM-DROP] Odrzucono przychodzący datagram od " + packet.getSocketAddress());
                    continue;
                }

                String raw = new String(packet.getData(), 0, packet.getLength(), StandardCharsets.UTF_8).trim();
                handleDatagram(socket, raw, packet.getSocketAddress());
            }
        }
    }

    private void handleDatagram(DatagramSocket socket, String raw, SocketAddress sender) {
        long now = System.currentTimeMillis();
        if (!raw.startsWith("{") || !raw.endsWith("}")) {
            sendJson(socket, errJson(0, "Niepoprawny format JSON"), sender);
            return;
        }

        String typeRaw = extractStringField(raw, "type", null);
        Integer seqObj = extractIntField(raw, "seq");
        if (typeRaw == null || seqObj == null) {
            sendJson(socket, errJson(0, "Brak wymaganego pola 'type' lub 'seq'"), sender);
            return;
        }

        String type = typeRaw.trim().toUpperCase(Locale.ROOT);
        int seq = seqObj;

        Player existing = playersByAddr.get(sender);
        if (existing != null) {
            existing.lastSeenMs = now;
        }

        if (isCriticalCommand(type)) {
            if (existing != null) {
                if (seq == existing.lastSeq && !existing.lastResponses.isEmpty()) {
                    for (String cached : existing.lastResponses) {
                        sendJson(socket, cached, sender);
                    }
                    return;
                }
                if (seq < existing.lastSeq) {
                    sendJson(socket, errJson(seq, "Starszy numer sekwencyjny"), sender);
                    return;
                }
            } else {
                CachedAddrResponse cachedPre = preJoinCache.get(sender);
                if (cachedPre != null && seq == cachedPre.seq() && !cachedPre.responses().isEmpty()) {
                    for (String cached : cachedPre.responses()) {
                        sendJson(socket, cached, sender);
                    }
                    return;
                }
            }
        }

        switch (type) {
            case "PING" -> sendJson(socket, "{\"type\":\"PONG\",\"ack\":" + seq + "}", sender);
            case "JOIN" -> handleJoin(socket, sender, seq, extractStringField(raw, "nick", ""), now);
            case "LEAVE" -> handleLeave(socket, sender, seq, existing);
            case "LOOK" -> requirePlayer(socket, sender, seq, existing, p -> {
                String ack = ackJson(seq);
                String state = stateJson(p.roomId, nextStateVersion());
                sendJson(socket, ack, sender);
                sendJson(socket, state, sender);
            });
            case "MOVE" -> requirePlayer(socket, sender, seq, existing,
                    p -> handleMove(socket, p, seq, extractStringField(raw, "dir", "").trim().toLowerCase(Locale.ROOT)));
            case "SAY" -> requirePlayer(socket, sender, seq, existing,
                    p -> handleSay(socket, p, seq, extractStringField(raw, "text", "")));
            default -> sendJson(socket, errJson(seq, "Nieznany typ wiadomości: " + type), sender);
        }
    }

    private void handleJoin(DatagramSocket socket, SocketAddress sender, int seq, String nickInput, long now) {
        String nick = nickInput.trim();
        if (nick.isEmpty()) {
            String err = errJson(seq, "Nick nie może być pusty");
            preJoinCache.put(sender, new CachedAddrResponse(seq, List.of(err)));
            sendJson(socket, err, sender);
            return;
        }
        if (playersByAddr.containsKey(sender)) {
            sendJson(socket, errJson(seq, "Już jesteś w grze"), sender);
            return;
        }
        if (!activeNicks.add(nick)) {
            String err = errJson(seq, "Nick zajęty");
            preJoinCache.put(sender, new CachedAddrResponse(seq, List.of(err)));
            sendJson(socket, err, sender);
            return;
        }

        Player p = new Player(sender, nick, startRoomId, now);
        p.lastSeq = seq;
        int ver = nextStateVersion();
        String okMsg = "{\"type\":\"OK\",\"ack\":" + seq + ",\"nick\":\"" + escapeJson(nick)
                + "\",\"message\":\"Witaj, " + escapeJson(nick) + "!\",\"state\":" + stateObj(p.roomId, ver) + "}";
        p.lastResponses = List.of(okMsg);
        playersByAddr.put(sender, p);
        preJoinCache.put(sender, new CachedAddrResponse(seq, List.of(okMsg)));

        sendJson(socket, okMsg, sender);
        broadcastEvent(socket, p.roomId, nick + " wchodzi do lokacji.", sender);
    }

    private void handleLeave(DatagramSocket socket, SocketAddress sender, int seq, Player existing) {
        if (existing == null) {
            sendJson(socket, errJson(seq, "Nie jesteś zalogowany"), sender);
            return;
        }
        String nick = existing.nick;
        removePlayer(socket, existing, nick + " opuszcza grę.");
        sendJson(socket, ackJson(seq), sender);
    }

    private void handleMove(DatagramSocket socket, Player p, int seq, String direction) {
        Room current = rooms.get(p.roomId);
        if (current == null) {
            sendJson(socket, errJson(seq, "Błąd bieżącej lokacji gracza"), p.address);
            return;
        }
        String targetRoomId = current.exits.get(direction);
        if (targetRoomId == null || !rooms.containsKey(targetRoomId)) {
            sendJson(socket, errJson(seq, "Brak wyjścia w kierunku: " + direction), p.address);
            return;
        }

        String oldRoomId = p.roomId;
        p.roomId = targetRoomId;
        p.lastSeq = seq;
        int ver = nextStateVersion();

        String ack = ackJson(seq);
        String state = stateJson(targetRoomId, ver);
        p.lastResponses = List.of(ack, state);

        sendJson(socket, ack, p.address);
        sendJson(socket, state, p.address);

        broadcastEvent(socket, oldRoomId, p.nick + " idzie w kierunku: " + direction + ".", p.address);
        broadcastEvent(socket, targetRoomId, p.nick + " przychodzi do lokacji.", p.address);
    }

    private void handleSay(DatagramSocket socket, Player p, int seq, String text) {
        if (text.isBlank()) {
            sendJson(socket, errJson(seq, "Wiadomość nie może być pusta"), p.address);
            return;
        }
        p.lastSeq = seq;
        String ack = ackJson(seq);
        String eventId = "evt-" + eventIdCounter.getAndIncrement();
        String chat = "{\"type\":\"CHAT\",\"eventId\":\"" + eventId
                + "\",\"from\":\"" + escapeJson(p.nick)
                + "\",\"text\":\"" + escapeJson(text) + "\"}";

        p.lastResponses = List.of(ack);
        sendJson(socket, ack, p.address);
        broadcastToRoom(socket, p.roomId, chat, null);
    }

    private void cleanupInactivePlayers(DatagramSocket socket, long now) {
        List<Player> timedOut = new ArrayList<>();
        for (Player p : playersByAddr.values()) {
            if (now - p.lastSeenMs > TIMEOUT_MS) {
                timedOut.add(p);
            }
        }
        for (Player p : timedOut) {
            removePlayer(socket, p, p.nick + " rozłączył się (brak aktywności > 15s).");
        }
    }

    private void removePlayer(DatagramSocket socket, Player p, String roomNotice) {
        if (playersByAddr.remove(p.address, p)) {
            activeNicks.remove(p.nick);
            preJoinCache.remove(p.address);
            broadcastEvent(socket, p.roomId, roomNotice, p.address);
        }
    }

    private void broadcastEvent(DatagramSocket socket, String roomId, String message, SocketAddress exclude) {
        String eventId = "evt-" + eventIdCounter.getAndIncrement();
        String ev = "{\"type\":\"EVENT\",\"eventId\":\"" + eventId
                + "\",\"roomId\":\"" + escapeJson(roomId)
                + "\",\"text\":\"" + escapeJson(message) + "\"}";
        broadcastToRoom(socket, roomId, ev, exclude);
    }

    private void broadcastToRoom(DatagramSocket socket, String roomId, String jsonMessage, SocketAddress exclude) {
        for (Player p : playersByAddr.values()) {
            if (roomId.equals(p.roomId) && !p.address.equals(exclude)) {
                sendJson(socket, jsonMessage, p.address);
            }
        }
    }

    private String stateObj(String roomId, int stateVersion) {
        Room r = rooms.get(roomId);
        List<String> exitsJson = new ArrayList<>();
        for (Map.Entry<String, String> e : r.exits.entrySet()) {
            exitsJson.add("\"" + escapeJson(e.getKey()) + "\":\"" + escapeJson(e.getValue()) + "\"");
        }
        List<String> playersJson = new ArrayList<>();
        for (Player p : playersByAddr.values()) {
            if (roomId.equals(p.roomId)) {
                playersJson.add("\"" + escapeJson(p.nick) + "\"");
            }
        }
        return "{\"roomId\":\"" + escapeJson(r.id) + "\""
                + ",\"stateVersion\":" + stateVersion
                + ",\"name\":\"" + escapeJson(r.name) + "\""
                + ",\"description\":\"" + escapeJson(r.description) + "\""
                + ",\"exits\":{" + String.join(",", exitsJson) + "}"
                + ",\"players\":[" + String.join(",", playersJson) + "]}";
    }

    private String stateJson(String roomId, int stateVersion) {
        Room r = rooms.get(roomId);
        List<String> exitsJson = new ArrayList<>();
        for (Map.Entry<String, String> e : r.exits.entrySet()) {
            exitsJson.add("\"" + escapeJson(e.getKey()) + "\":\"" + escapeJson(e.getValue()) + "\"");
        }
        List<String> playersJson = new ArrayList<>();
        for (Player p : playersByAddr.values()) {
            if (roomId.equals(p.roomId)) {
                playersJson.add("\"" + escapeJson(p.nick) + "\"");
            }
        }
        return "{\"type\":\"STATE\""
                + ",\"roomId\":\"" + escapeJson(r.id) + "\""
                + ",\"stateVersion\":" + stateVersion
                + ",\"name\":\"" + escapeJson(r.name) + "\""
                + ",\"description\":\"" + escapeJson(r.description) + "\""
                + ",\"exits\":{" + String.join(",", exitsJson) + "}"
                + ",\"players\":[" + String.join(",", playersJson) + "]}";
    }

    private String ackJson(int ack) {
        return "{\"type\":\"ACK\",\"ack\":" + ack + "}";
    }

    private String errJson(int ack, String message) {
        return "{\"type\":\"ERR\",\"ack\":" + ack + ",\"message\":\"" + escapeJson(message) + "\"}";
    }

    private boolean isCriticalCommand(String type) {
        return switch (type) {
            case "JOIN", "LEAVE", "MOVE", "SAY" -> true;
            default -> false;
        };
    }

    private int nextStateVersion() {
        return stateVersionCounter.getAndIncrement();
    }

    private boolean shouldSimulate(int percent) {
        return percent > 0 && random.nextInt(100) < percent;
    }

    private void sendJson(DatagramSocket socket, String text, SocketAddress target) {
        byte[] data = text.getBytes(StandardCharsets.UTF_8);
        if (data.length > MAX_PAYLOAD_BYTES) {
            System.err.println("Pominięto datagram do " + target + " – przekroczono limit " + MAX_PAYLOAD_BYTES + " B (" + data.length + " B)");
            return;
        }
        int copies = shouldSimulate(dupPercent) ? 2 : 1;
        for (int i = 0; i < copies; i++) {
            try {
                socket.send(new DatagramPacket(data, data.length, target));
            } catch (IOException e) {
                System.err.println("Błąd wysyłania do " + target + ": " + e.getMessage());
            }
        }
    }

    @FunctionalInterface
    interface PlayerAction {
        void run(Player p);
    }

    private void requirePlayer(DatagramSocket socket, SocketAddress sender, int seq, Player p, PlayerAction action) {
        if (p == null) {
            sendJson(socket, errJson(seq, "Najpierw wyślij JOIN"), sender);
            return;
        }
        action.run(p);
    }

    public static void main(String[] args) throws Exception {
        int port = DEFAULT_PORT;
        int drop = 0;
        int dup = 0;

        for (int i = 0; i < args.length; i++) {
            if ("--port".equals(args[i]) && i + 1 < args.length) {
                port = Integer.parseInt(args[++i]);
            } else if ("--drop".equals(args[i]) && i + 1 < args.length) {
                drop = Integer.parseInt(args[++i]);
            } else if ("--dup".equals(args[i]) && i + 1 < args.length) {
                dup = Integer.parseInt(args[++i]);
            }
        }

        new MudServer(drop, dup).start(port);
    }
}