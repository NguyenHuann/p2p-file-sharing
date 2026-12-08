package com.mycompany.p2pfilesharing.network.tcp;

import com.mycompany.p2pfilesharing.model.FileManifest;
import com.mycompany.p2pfilesharing.utils.HashUtils;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.RandomAccessFile;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * TCP Client gửi file trực tiếp 1-1 qua lệnh PUSH:
 * Đọc từng mảnh 64 KB bằng RandomAccessFile từ vị trí offset mà máy nhận trả về,
 * đính kèm SHA-1 từng mảnh để kiểm tra toàn vẹn và hỗ trợ Pause/Resume/Retry.
 */
public class FileSender implements Runnable {

    public static final int CHUNK_SIZE = FileReceiver.CHUNK_SIZE;
    private static final int MAX_RETRIES = 3;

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

    private final String targetIp;
    private final int targetPort;
    private final File fileToSend;
    private final String senderPeerName;
    private volatile FileSenderListener listener;

    private String fileName;
    private String sha1;
    private String folderName = "";
    private volatile long totalBytes;
    private volatile long bytesSent;

    private volatile boolean running;
    private volatile boolean paused;
    private volatile boolean cancelled;
    private volatile Socket activeSocket;
    private final AtomicBoolean started = new AtomicBoolean();
    private final Object pauseLock = new Object();

    public FileSender(String ip, int port, File file) {
        this(ip, port, file, "Peer", null);
    }

    public FileSender(String ip, int port, File file, String name) {
        this(ip, port, file, name, null);
    }

    public FileSender(String ip, int port, File file, String name, FileSenderListener listener) {
        this.targetIp = ip;
        this.targetPort = port;
        this.fileToSend = file;
        this.senderPeerName = name != null ? name : "Peer";
        this.listener = listener;
        this.fileName = file == null ? "" : file.getName();
        this.totalBytes = file == null ? 0 : file.length();
    }

    public FileSender(
            String ip,
            int port,
            SharedFileRegistry.Prepared prepared,
            String name,
            FileSenderListener listener
    ) {
        this(ip, port, prepared.file(), name, listener);
        FileManifest manifest = prepared.manifest();
        this.fileName = manifest.fileName();
        this.totalBytes = manifest.size();
        this.sha1 = manifest.sha1();
        this.folderName = manifest.folderName();
    }

    public void setListener(FileSenderListener listener) {
        this.listener = listener;
    }

    public void start() {
        new Thread(this, "P2P-FileSender").start();
    }

    public void pause() {
        if (running) {
            paused = true;
            if (listener != null) {
                listener.onPaused(currentFileName(), bytesSent);
            }
        }
    }

    public void resume() {
        boolean wasPaused = paused;
        synchronized (pauseLock) {
            paused = false;
            pauseLock.notifyAll();
        }
        if (wasPaused && !cancelled && listener != null) {
            listener.onResumed(currentFileName(), bytesSent);
        }
    }

    public void stop() {
        cancelled = true;
        resume();
        FileReceiver.closeQuietly(activeSocket);
    }

    public boolean isPaused() {
        return paused;
    }

    public boolean isCancelled() {
        return cancelled;
    }

    public boolean isRunning() {
        return running;
    }

    public long getBytesSent() {
        return bytesSent;
    }

    public long getTotalBytes() {
        return totalBytes;
    }

    public File getFileToSend() {
        return fileToSend;
    }

    private String currentFileName() {
        return fileName != null && !fileName.isEmpty() ? fileName : (fileToSend == null ? "" : fileToSend.getName());
    }

    @Override
    public void run() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        running = true;
        try {
            checkNotCancelled();
            prepareMetadata();

            for (int attempt = 0; ; attempt++) {
                try {
                    sendOnce();
                    break;
                } catch (IOException e) {
                    checkNotCancelled();
                    if (attempt >= MAX_RETRIES || e instanceof ProtocolFailure) {
                        throw e;
                    }
                    if (listener != null) {
                        listener.onRetrying(currentFileName(), attempt + 1, e.getMessage());
                    }
                    sleepBeforeRetry(attempt);
                    awaitActive();
                }
            }

            if (cancelled) {
                if (listener != null) {
                    listener.onStopped(currentFileName(), bytesSent);
                }
            } else if (listener != null) {
                listener.onCompleted(currentFileName(), totalBytes);
            }
        } catch (Exception e) {
            if (listener != null) {
                if (cancelled) {
                    listener.onStopped(currentFileName(), bytesSent);
                } else {
                    listener.onError(currentFileName(), e.getMessage(), e);
                }
            }
        } finally {
            running = false;
        }
    }

    private void prepareMetadata() throws IOException {
        if (fileToSend == null || !fileToSend.isFile()) {
            throw new IOException("File không tồn tại: " + fileToSend);
        }
        if (sha1 != null && !sha1.isEmpty()) {
            return;
        }
        totalBytes = fileToSend.length();
        fileName = fileToSend.getName();
        folderName = "";
        sha1 = HashUtils.calculateFileSHA1(fileToSend);
        if (!FileManifest.validHash(sha1)) {
            throw new IOException("Không tính được mã băm SHA-1 của file");
        }
    }

    private void sendOnce() throws IOException {
        awaitActive();
        Socket socket = FileReceiver.connect(targetIp, targetPort);
        activeSocket = socket;
        if (cancelled) {
            FileReceiver.closeQuietly(socket);
            throw new InterruptedIOException("Đã hủy truyền tải");
        }

        try (socket;
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             RandomAccessFile raf = new RandomAccessFile(fileToSend, "r")) {

            // 1. Gửi thông tin file và chờ máy nhận trả về vị trí offset
            FileReceiver.sendCommand(out, "PUSH");
            out.writeUTF(senderPeerName);
            out.writeUTF(fileName);
            out.writeLong(totalBytes);
            out.writeUTF(sha1);
            out.writeUTF(folderName);
            out.flush();

            String status = readReply(in);
            if (cancelled) {
                return;
            }
            if (status.startsWith("BUSY")) {
                throw new IOException(status);
            }
            if (!"READY".equals(status)) {
                throw new ProtocolFailure(status);
            }

            long offset = in.readLong();
            if (offset < 0 || offset > totalBytes || (offset != totalBytes && offset % CHUNK_SIZE != 0)) {
                throw new ProtocolFailure("Offset không hợp lệ: " + offset);
            }

            bytesSent = offset;
            if (listener != null) {
                listener.onStart(fileName, totalBytes, offset);
            }

            // 2. Đọc từng mảnh 64 KB từ offset, tính SHA-1 và gửi qua TCP
            long lastBytes = offset;
            long lastTime = System.nanoTime();
            while (bytesSent < totalBytes) {
                if (!waitIfPaused(out, in)) {
                    return;
                }
                checkNotCancelled();

                int index = (int) (bytesSent / CHUNK_SIZE);
                int length = (int) Math.min(CHUNK_SIZE, totalBytes - bytesSent);
                byte[] buffer = new byte[length];
                raf.seek(bytesSent);
                raf.readFully(buffer);

                String chunkHash = HashUtils.calculateSHA1(buffer);
                out.writeInt(index);
                out.writeInt(length);
                out.writeUTF(chunkHash);
                out.write(buffer);
                out.flush();

                String reply = readReply(in);
                if (cancelled) {
                    return;
                }
                if (!"OK".equals(reply)) {
                    throw new ProtocolFailure("Peer trả về: " + reply);
                }

                bytesSent += length;
                long now = System.nanoTime();
                if (now - lastTime >= 150_000_000L || bytesSent == totalBytes) {
                    if (listener != null) {
                        int percent = totalBytes == 0 ? 100 : (int) (bytesSent * 100 / totalBytes);
                        double speed = (bytesSent - lastBytes) / 1_048_576.0 / Math.max(0.001, (now - lastTime) / 1e9);
                        listener.onProgress(fileName, bytesSent, totalBytes, percent, speed);
                    }
                    lastTime = now;
                    lastBytes = bytesSent;
                }
            }

            // 3. Báo kết thúc và chờ máy nhận kiểm tra toàn vẹn toàn file
            if (!waitIfPaused(out, in)) {
                return;
            }
            checkNotCancelled();
            out.writeInt(-1);
            out.flush();

            socket.setSoTimeout(FileReceiver.FINALIZE_TIMEOUT);
            String finalReply = readReply(in);
            if (!cancelled && !"SUCCESS".equals(finalReply)) {
                throw new ProtocolFailure("Peer trả về: " + finalReply);
            }
        } finally {
            activeSocket = null;
        }
    }

    private boolean waitIfPaused(DataOutputStream out, DataInputStream in) throws IOException {
        while (paused && !cancelled) {
            out.writeInt(-2);
            out.flush();
            String reply = readReply(in);
            if (cancelled) {
                return false;
            }
            if (!"WAIT".equals(reply)) {
                throw new ProtocolFailure("Peer trả về: " + reply);
            }
            synchronized (pauseLock) {
                if (paused && !cancelled) {
                    try {
                        pauseLock.wait(500);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                        throw new InterruptedIOException("Đã hủy truyền tải");
                    }
                }
            }
        }
        return !cancelled;
    }

    private String readReply(DataInputStream in) throws IOException {
        String response;
        do {
            checkNotCancelled();
            response = in.readUTF();
        } while ("PAUSED".equals(response));

        if ("CANCELLED".equals(response)) {
            cancelled = true;
            return "CANCELLED";
        }
        return response;
    }

    private void awaitActive() throws IOException {
        synchronized (pauseLock) {
            while (paused && !cancelled) {
                try {
                    pauseLock.wait(500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException("Đã hủy truyền tải");
                }
            }
        }
        checkNotCancelled();
    }

    private void sleepBeforeRetry(int attempt) throws InterruptedIOException {
        synchronized (pauseLock) {
            try {
                pauseLock.wait(Math.min(3000L, (attempt + 1) * 500L));
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Đã hủy truyền tải");
            }
        }
    }

    private void checkNotCancelled() throws InterruptedIOException {
        if (cancelled || Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("Đã hủy truyền tải");
        }
    }

    private static final class ProtocolFailure extends IOException {
        ProtocolFailure(String message) {
            super(message);
        }
    }

    public static void main(String[] args) {
        if (args.length < 3) {
            throw new IllegalArgumentException("FileSender <IP> <port> <file>");
        }
        new FileSender(args[0], Integer.parseInt(args[1]), new File(args[2])).run();
    }
}
