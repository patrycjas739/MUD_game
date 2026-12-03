import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.SocketAddress;
import java.util.concurrent.ThreadLocalRandom;

public class FaultySocket {
    private final DatagramSocket socket;
    private final int dropPercent; // 0..100 (ruch wychodzący)
    private final int dupPercent;  // 0..100 (ruch wychodzący)

    public FaultySocket(DatagramSocket socket, int dropPercent, int dupPercent) {
        this.socket = socket;
        this.dropPercent = Math.max(0, Math.min(100, dropPercent));
        this.dupPercent = Math.max(0, Math.min(100, dupPercent));
    }

    public void send(byte[] data, SocketAddress target) throws IOException {
        if (data.length > Protocol.MAX_PAYLOAD_BYTES) {
            throw new IOException("Datagram przekracza limit " + Protocol.MAX_PAYLOAD_BYTES + " B");
        }
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        if (dropPercent > 0 && rnd.nextInt(100) < dropPercent) {
            return; // symulowana strata datagramu wychodzącego
        }
        DatagramPacket packet = new DatagramPacket(data, data.length, target);
        socket.send(packet);

        if (dupPercent > 0 && rnd.nextInt(100) < dupPercent) {
            socket.send(new DatagramPacket(data, data.length, target)); // symulowany duplikat
        }
    }

    public void receive(DatagramPacket packet) throws IOException {
        socket.receive(packet);
    }

    public DatagramSocket raw() {
        return socket;
    }
}