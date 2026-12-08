package com.mycompany.p2pfilesharing.network.tcp;

import com.mycompany.p2pfilesharing.model.FileManifest;
import com.mycompany.p2pfilesharing.model.Peer;
import com.mycompany.p2pfilesharing.model.SharedFile;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.net.Socket;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Các yêu cầu TCP ngắn gửi tới máy ngang hàng: tìm kiếm file (SEARCH) và nhắn tin (MESSAGE).
 */
public final class PeerClient {

    /** Cờ hủy gọn giúp đóng ngay socket đang chờ khi người dùng bấm dừng tìm nguồn. */
    public static final class CancelFlag {
        private volatile boolean cancelled;
        private final Set<Socket> sockets = ConcurrentHashMap.newKeySet();

        public void track(Socket socket) throws IOException {
            sockets.add(socket);
            if (cancelled) {
                release(socket);
                throw new InterruptedIOException("Đã hủy thao tác");
            }
        }

        public void release(Socket socket) {
            sockets.remove(socket);
            FileReceiver.closeQuietly(socket);
        }

        public void cancel() {
            cancelled = true;
            for (Socket socket : sockets) {
                release(socket);
            }
        }

        public boolean isCancelled() {
            return cancelled;
        }
    }

    private PeerClient() {
    }

    public static List<SharedFile> search(Peer peer, String keyword) throws IOException {
        return search(peer, keyword, null);
    }

    public static List<SharedFile> search(Peer peer, String keyword, CancelFlag cancelFlag) throws IOException {
        Socket connection = FileReceiver.connect(peer.getIpAddress(), peer.getTcpPort());
        if (cancelFlag != null) {
            cancelFlag.track(connection);
        }
        try (Socket socket = connection;
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()))) {

            FileReceiver.sendCommand(out, "SEARCH");
            out.writeUTF(keyword);
            out.flush();

            String status = in.readUTF();
            if (!"READY".equals(status)) {
                throw new IOException("Peer trả về: " + status);
            }

            int count = in.readInt();
            if (count < 0 || count > 500) {
                throw new IOException("Số kết quả tìm kiếm không hợp lệ");
            }
            List<SharedFile> results = new ArrayList<>(count);
            for (int i = 0; i < count; i++) {
                results.add(new SharedFile(FileManifest.read(in), peer));
            }
            return results;
        } finally {
            if (cancelFlag != null) {
                cancelFlag.release(connection);
            }
        }
    }

    public static void sendMessage(Peer peer, String sender, String text) throws IOException {
        try (Socket socket = FileReceiver.connect(peer.getIpAddress(), peer.getTcpPort());
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()))) {

            FileReceiver.sendCommand(out, "MESSAGE");
            out.writeUTF(sender);
            out.writeUTF(text);
            out.flush();

            String status = in.readUTF();
            if (!"SUCCESS".equals(status)) {
                throw new IOException(status);
            }
        }
    }
}
