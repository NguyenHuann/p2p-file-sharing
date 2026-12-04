package com.mycompany.p2pfilesharing.network.tcp;

import com.mycompany.p2pfilesharing.model.*;
import java.io.*;
import java.net.Socket;
import java.util.*;

/** Các yêu cầu TCP ngắn chạy ngoài luồng giao diện. */
public final class PeerClient {
    private PeerClient() { }
    public static List<SharedFile> search(Peer peer, String keyword) throws IOException {
        return search(peer, keyword, null);
    }
    public static List<SharedFile> search(Peer peer, String keyword, TransferControl control) throws IOException {
        Socket connection = TransferProtocol.connect(peer.getIpAddress(), peer.getTcpPort());
        if (control != null) control.track(connection);
        try (Socket socket = connection;
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()))) {
            TransferProtocol.command(out, "SEARCH"); out.writeUTF(keyword); out.flush();
            TransferProtocol.requireReady(in); int count = in.readInt();
            if (count < 0 || count > 500) throw new IOException("Số kết quả tìm kiếm không hợp lệ");
            List<SharedFile> results = new ArrayList<>();
            for (int i = 0; i < count; i++) results.add(new SharedFile(FileManifest.read(in), peer));
            return results;
        } finally { if (control != null) control.release(connection); }
    }
    public static void sendMessage(Peer peer, String sender, String text) throws IOException {
        try (Socket socket = TransferProtocol.connect(peer.getIpAddress(), peer.getTcpPort());
             DataOutputStream out = new DataOutputStream(socket.getOutputStream());
             DataInputStream in = new DataInputStream(socket.getInputStream())) {
            TransferProtocol.command(out, "MESSAGE"); out.writeUTF(sender); out.writeUTF(text); out.flush();
            String status = in.readUTF();
            if (!"SUCCESS".equals(status)) throw new IOException(status);
        }
    }
}
