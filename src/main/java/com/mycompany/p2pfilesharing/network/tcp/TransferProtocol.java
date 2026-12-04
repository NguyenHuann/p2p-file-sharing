package com.mycompany.p2pfilesharing.network.tcp;

import java.io.*;
import java.net.*;

public final class TransferProtocol {
    public static final String VERSION = "P2P/2";
    public static final int CONNECT_TIMEOUT = 3000;
    public static final int READ_TIMEOUT = 15000;
    private TransferProtocol() { }

    public static Socket connect(String ip, int port) throws IOException {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(ip, port), CONNECT_TIMEOUT);
            socket.setSoTimeout(READ_TIMEOUT);
            return socket;
        } catch (IOException | RuntimeException e) { socket.close(); throw e; }
    }
    public static void command(DataOutputStream out, String command) throws IOException {
        out.writeUTF(VERSION); out.writeUTF(command);
    }
    public static void requireReady(DataInputStream in) throws IOException {
        String status = in.readUTF();
        if (!"READY".equals(status)) throw new IOException("Peer trả về: " + status);
    }
}
