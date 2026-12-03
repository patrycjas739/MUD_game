import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

public class World {
    public record Room(String id, String name, String description, Map<String, String> exits) {}

    private final Map<String, Room> rooms = new LinkedHashMap<>();
    private final String startRoomId;
    // roomId -> zbiór nicków obecnych graczy
    private final Map<String, Set<String>> roomPlayers = new ConcurrentHashMap<>();
    private final AtomicInteger stateVersion = new AtomicInteger(1);

    public World(Path jsonPath) throws IOException {
        String content = Files.readString(jsonPath, StandardCharsets.UTF_8);
        Object parsed = new Protocol.JsonParser(content).parseValue();
        if (!(parsed instanceof Map<?, ?> root)) {
            throw new IllegalArgumentException("Niepoprawny plik świata");
        }
        Object startObj = root.get("start");
        if (!(startObj instanceof String start) || start.isBlank()) {
            throw new IllegalArgumentException("Brak pola 'start' w świecie");
        }
        this.startRoomId = start;

        Object roomsObj = root.get("rooms");
        if (!(roomsObj instanceof Map<?, ?> roomsMap)) {
            throw new IllegalArgumentException("Brak pola 'rooms' w świecie");
        }

        for (Map.Entry<?, ?> entry : roomsMap.entrySet()) {
            String id = String.valueOf(entry.getKey());
            if (!(entry.getValue() instanceof Map<?, ?> rMap)) continue;
            String name = String.valueOf(rMap.get("name"));
            String desc = String.valueOf(rMap.get("description"));
            Map<String, String> exits = new LinkedHashMap<>();
            if (rMap.get("exits") instanceof Map<?, ?> exMap) {
                for (Map.Entry<?, ?> ex : exMap.entrySet()) {
                    exits.put(String.valueOf(ex.getKey()), String.valueOf(ex.getValue()));
                }
            }
            rooms.put(id, new Room(id, name, desc, Collections.unmodifiableMap(exits)));
            roomPlayers.put(id, ConcurrentHashMap.newKeySet());
        }

        if (!rooms.containsKey(startRoomId)) {
            throw new IllegalArgumentException("Lokacja startowa nie istnieje: " + startRoomId);
        }
    }

    public String getStartRoomId() {
        return startRoomId;
    }

    public Room getRoom(String roomId) {
        return rooms.get(roomId);
    }

    public int nextStateVersion() {
        return stateVersion.incrementAndGet();
    }

    public void addPlayer(String roomId, String nick) {
        Set<String> set = roomPlayers.get(roomId);
        if (set != null) set.add(nick);
    }

    public void removePlayer(String roomId, String nick) {
        Set<String> set = roomPlayers.get(roomId);
        if (set != null) set.remove(nick);
    }

    public List<String> getPlayersInRoom(String roomId) {
        Set<String> set = roomPlayers.get(roomId);
        if (set == null) return List.of();
        return List.copyOf(set);
    }

    public Map<String, Object> buildStatePayload(String roomId, int version) {
        Room room = rooms.get(roomId);
        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("type", "STATE");
        payload.put("roomId", room.id());
        payload.put("stateVersion", version);
        payload.put("name", room.name());
        payload.put("description", room.description());
        payload.put("exits", room.exits());
        payload.put("players", getPlayersInRoom(roomId));
        return payload;
    }
}