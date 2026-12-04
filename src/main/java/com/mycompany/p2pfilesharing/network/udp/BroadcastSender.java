package com.mycompany.p2pfilesharing.network.udp;

import java.net.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Consumer;

/** Phát nhận diện qua các giao diện LAN; không phụ thuộc kết nối Internet. */
public class BroadcastSender implements Runnable {
    private final int udpPort;
    private volatile int tcpPort;
    private volatile String peerName;
    private static final long BROADCAST_INTERVAL = 3000;
    private volatile boolean running;
    private DatagramSocket socket;
    private Thread senderThread;
    private final Object wake = new Object();
    private Consumer<String> onError = message -> { };

    public BroadcastSender(String name, int tcpPort, int udpPort) { peerName = name; this.tcpPort = tcpPort; this.udpPort = udpPort; }
    public void setOnError(Consumer<String> callback) { onError = callback; }
    public void updateIdentity(String name, int port) { peerName = name; tcpPort = port; sendNow(); }
    public void start() {
        if (running) return;
        running = true; senderThread = new Thread(this, "UDP-Broadcast-Sender"); senderThread.start();
    }
    @Override public void run() {
        try (DatagramSocket sender = new DatagramSocket()) {
            socket = sender; sender.setBroadcast(true);
            while (running) {
                Set<InetAddress> addresses = new LinkedHashSet<>();
                for (NetworkInterface network : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                    if (network.isUp() && !network.isLoopback()) {
                        for (InterfaceAddress address : network.getInterfaceAddresses())
                            if (address.getBroadcast() != null) addresses.add(address.getBroadcast());
                    }
                }
                addresses.add(InetAddress.getByName("255.255.255.255"));
                byte[] bytes = ("PEER|" + peerName + "|" + localIp() + "|" + tcpPort).getBytes(StandardCharsets.UTF_8);
                boolean delivered = false;
                for (InetAddress address : addresses) {
                    try { sender.send(new DatagramPacket(bytes, bytes.length, address, udpPort)); delivered = true; }
                    catch (Exception ignored) { }
                }
                if (!delivered && running) onError.accept("Không phát được UDP broadcast; kiểm tra card mạng");
                synchronized (wake) { if (running) wake.wait(BROADCAST_INTERVAL); }
            }
        } catch (Exception e) { if (running) onError.accept(e.getMessage()); }
        finally { running = false; }
    }
    public static String localIp() {
        try {
            for (NetworkInterface network : Collections.list(NetworkInterface.getNetworkInterfaces())) {
                if (network.isUp() && !network.isLoopback()) {
                    for (InetAddress address : Collections.list(network.getInetAddresses()))
                        if (address instanceof Inet4Address && address.isSiteLocalAddress()) return address.getHostAddress();
                }
            }
        } catch (SocketException ignored) { }
        return "127.0.0.1";
    }
    public void sendNow() { synchronized (wake) { wake.notifyAll(); } }
    public void stop() {
        running = false; sendNow();
        if (socket != null) socket.close();
        if (senderThread != null) senderThread.interrupt();
    }
}
