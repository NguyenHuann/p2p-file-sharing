package com.mycompany.p2pfilesharing.network.tcp;

import com.mycompany.p2pfilesharing.model.FileManifest;
import com.mycompany.p2pfilesharing.utils.HashUtils;
import java.io.*;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicBoolean;

/** Gửi từng mảnh có xác nhận; kết nối lại dùng trạng thái đã xác minh ở máy nhận. */
public class FileSender extends TransferControl implements Runnable {
    public static final int CHUNK_SIZE = FileManifest.CHUNK_SIZE;
    public interface FileSenderListener {
        default void onStart(String fileName, long totalBytes, long startOffset) { }
        default void onProgress(String fileName, long bytesSent, long totalBytes, int percent, double speedMBs) { }
        default void onPaused(String fileName, long currentBytes) { }
        default void onResumed(String fileName, long currentBytes) { }
        default void onRetrying(String fileName, int attempt, String reason) { }
        default void onCompleted(String fileName, long totalBytes) { }
        default void onStopped(String fileName, long bytesSent) { }
        default void onError(String fileName, String errorMessage, Exception ex) { }
    }
    private final String targetIp, senderPeerName;
    private final int targetPort;
    private final File fileToSend;
    private volatile FileSenderListener listener;
    private volatile long bytesSent, totalBytes;
    private FileManifest manifest;
    private final AtomicBoolean started = new AtomicBoolean();
    private long lastTime, lastBytes;

    public FileSender(String ip, int port, File file) { this(ip, port, file, "Peer", null); }
    public FileSender(String ip, int port, File file, String name) { this(ip, port, file, name, null); }
    public FileSender(String ip, int port, File file, String name, FileSenderListener listener) {
        targetIp = ip; targetPort = port; fileToSend = file; senderPeerName = name; this.listener = listener;
        totalBytes = file == null ? 0 : file.length();
    }
    public FileSender(String ip, int port, SharedFileRegistry.Prepared prepared, String name, FileSenderListener listener) {
        this(ip, port, prepared.file(), name, listener); manifest = prepared.manifest();
    }
    public void setListener(FileSenderListener listener) { this.listener = listener; }
    public void start() { new Thread(this, "P2P-FileSender").start(); }
    @Override public void pause() {
        super.pause();
        if (running && listener != null) listener.onPaused(fileName(), bytesSent);
    }
    @Override public void resume() {
        boolean wasPaused = paused; super.resume();
        if (wasPaused && !cancelled && listener != null) listener.onResumed(fileName(), bytesSent);
    }
    private String fileName() { return manifest != null ? manifest.fileName() : fileToSend == null ? "" : fileToSend.getName(); }

    @Override public void run() {
        if (!started.compareAndSet(false, true)) return;
        running = true;
        try {
            checkCancelled();
            if (manifest == null) manifest = FileManifest.create(fileToSend);
            totalBytes = manifest.size();
            for (int attempt = 0; ; attempt++) {
                try { sendOnce(); break; }
                catch (IOException e) {
                    checkCancelled();
                    if (attempt >= 4 || e instanceof ProtocolFailure) throw e;
                    if (listener != null) listener.onRetrying(fileName(), attempt + 1, e.getMessage());
                    synchronized (pauseLock) {
                        try { pauseLock.wait(Math.min(3000, (attempt + 1) * 500L)); }
                        catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); checkCancelled(); }
                    }
                    awaitActive();
                }
            }
            if (listener != null) listener.onCompleted(fileName(), totalBytes);
        } catch (Exception e) {
            if (listener != null) {
                if (cancelled) listener.onStopped(fileName(), bytesSent);
                else listener.onError(fileName(), e.getMessage(), e);
            }
        } finally { running = false; }
    }
    private void sendOnce() throws IOException {
        awaitActive();
        Socket socket = track(TransferProtocol.connect(targetIp, targetPort));
        try (DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             RandomAccessFile raf = new RandomAccessFile(fileToSend, "r")) {
            TransferProtocol.command(out, "PUSH"); out.writeUTF(senderPeerName); manifest.write(out); out.flush();
            String status;
            do { checkCancelled(); status = in.readUTF(); } while ("PREPARING".equals(status));
            if (status.startsWith("BUSY")) throw new IOException(status);
            if (!"READY".equals(status)) throw new ProtocolFailure(status);
            long offset = in.readLong();
            if (offset < 0 || offset > totalBytes || (offset != totalBytes && offset % CHUNK_SIZE != 0))
                throw new ProtocolFailure("Offset không hợp lệ");
            bytesSent = offset; lastBytes = offset; lastTime = System.nanoTime();
            if (listener != null) listener.onStart(fileName(), totalBytes, offset);
            for (int index = offset == totalBytes ? manifest.chunkCount() : (int) (offset / CHUNK_SIZE); index < manifest.chunkCount(); index++) {
                while (paused && !cancelled) {
                    out.writeInt(-2); out.flush(); expect(in, "WAIT");
                    synchronized (pauseLock) {
                        try { pauseLock.wait(500); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); checkCancelled(); }
                    }
                }
                checkCancelled();
                byte[] bytes = new byte[manifest.chunkLength(index)];
                raf.seek((long) index * CHUNK_SIZE); raf.readFully(bytes);
                String hash = HashUtils.calculateSHA1(bytes);
                if (!hash.equals(manifest.chunkHashes().get(index))) throw new ProtocolFailure("File nguồn thay đổi trong lúc gửi");
                out.writeInt(index); out.writeInt(bytes.length); out.writeUTF(hash); out.write(bytes); out.flush();
                expect(in, "OK");
                bytesSent = Math.min(totalBytes, (long) (index + 1) * CHUNK_SIZE);
                long now = System.nanoTime();
                if (now - lastTime >= 150_000_000 || bytesSent == totalBytes) {
                    double speed = (bytesSent - lastBytes) / 1048576.0 / Math.max(0.001, (now - lastTime) / 1e9);
                    if (listener != null) listener.onProgress(fileName(), bytesSent, totalBytes,
                            totalBytes == 0 ? 100 : (int) (bytesSent * 100 / totalBytes), speed);
                    lastTime = now; lastBytes = bytesSent;
                }
            }
            checkCancelled(); out.writeInt(-1); out.flush(); expect(in, "SUCCESS");
        } finally { release(socket); }
    }
    private void expect(DataInputStream in, String expected) throws IOException {
        String response;
        do { checkCancelled(); response = in.readUTF(); } while ("PAUSED".equals(response) || "VERIFYING".equals(response));
        if ("CANCELLED".equals(response)) { cancelled = true; throw new InterruptedIOException("Máy nhận đã hủy truyền tải"); }
        if (!expected.equals(response)) throw new ProtocolFailure("Peer trả về: " + response);
    }
    private static class ProtocolFailure extends IOException { ProtocolFailure(String message) { super(message); } }
    public long getBytesSent() { return bytesSent; }
    public long getTotalBytes() { return totalBytes; }
    public File getFileToSend() { return fileToSend; }
    public static void main(String[] args) {
        if (args.length < 3) throw new IllegalArgumentException("FileSender <IP> <port> <file>");
        new FileSender(args[0], Integer.parseInt(args[1]), new File(args[2])).run();
    }
}
