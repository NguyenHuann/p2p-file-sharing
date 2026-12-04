package com.mycompany.p2pfilesharing.network.tcp;

import com.mycompany.p2pfilesharing.model.FileManifest;
import com.mycompany.p2pfilesharing.utils.HashUtils;
import java.io.*;
import java.net.*;
import java.util.Set;
import java.util.concurrent.*;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;

/** Dịch vụ TCP đồng thời: nhận file, tìm file, cung cấp mảnh và nhận tin nhắn. */
public class FileReceiver implements Runnable {
    public static final int DEFAULT_PORT = 9000, CHUNK_SIZE = FileManifest.CHUNK_SIZE;
    public interface FileReceiverListener {
        default void onStart(String fileName, String senderIp, long totalBytes, long startOffset) { }
        default void onProgress(String fileName, long bytesReceived, long totalBytes, int percent, double speedMBs) { }
        default void onPaused(String fileName, long currentBytes) { }
        default void onResumed(String fileName, long currentBytes) { }
        default void onCompleted(String fileName, File savedFile, long totalBytes) { }
        default void onStopped(String fileName, long bytesReceived) { }
        default void onError(String fileName, String errorMessage, Exception ex) { }
        default void onFinished() { }
    }
    private final int requestedPort;
    private volatile int port;
    private volatile File saveDirectory;
    private volatile boolean running, paused;
    private volatile ServerSocket serverSocket;
    private Thread serverThread;
    private volatile FileReceiverListener listener;
    private volatile Socket currentClientSocket;
    private volatile String currentFile = "";
    private volatile long currentBytes;
    private volatile boolean cancelCurrent;
    private final Object receiveLock = new Object(), pauseLock = new Object();
    private final Set<Socket> clients = ConcurrentHashMap.newKeySet();
    private final ExecutorService workers = new ThreadPoolExecutor(4, 12, 30, TimeUnit.SECONDS,
            new ArrayBlockingQueue<>(64), r -> new Thread(r, "P2P-TCP-Client"));
    private SharedFileRegistry registry;
    private BiConsumer<String, String> messageListener = (peer, text) -> { };
    private BooleanSupplier receiveAllowed = () -> true;

    public FileReceiver() { this(DEFAULT_PORT); }
    public FileReceiver(int port) { this(port, new File("./received_files"), null); }
    public FileReceiver(int port, File directory) { this(port, directory, null); }
    public FileReceiver(int port, File directory, FileReceiverListener listener) {
        requestedPort = port; this.port = port; saveDirectory = directory; this.listener = listener;
    }
    public void setListener(FileReceiverListener listener) { this.listener = listener; }
    public void setRegistry(SharedFileRegistry registry) { this.registry = registry; }
    public void setMessageListener(BiConsumer<String, String> listener) { messageListener = listener; }
    public void setReceiveAllowed(BooleanSupplier allowed) { receiveAllowed = allowed; }
    public void setSaveDirectory(File folder) { saveDirectory = folder; }
    public File getSaveDirectory() { return saveDirectory; }
    public int getPort() { return port; }
    public boolean isRunning() { return running; }
    public boolean isReceiving() { return currentClientSocket != null; }
    public boolean isPaused() { return paused; }
    public synchronized void start() throws IOException {
        if (running) return;
        if (workers.isShutdown()) throw new IOException("Dịch vụ đã đóng; hãy tạo dịch vụ nhận mới");
        serverSocket = new ServerSocket(requestedPort); port = serverSocket.getLocalPort(); running = true;
        serverThread = new Thread(this, "P2P-TCP-Server"); serverThread.start();
    }
    @Override public void run() {
        if (!running) {
            if (serverSocket != null) return;
            try { start(); } catch (IOException e) { error("", e); }
            return;
        }
        try {
            while (running) {
                Socket client = serverSocket.accept(); clients.add(client);
                client.setSoTimeout(TransferProtocol.READ_TIMEOUT);
                try { workers.execute(() -> handle(client)); }
                catch (RejectedExecutionException e) { clients.remove(client); close(client); }
            }
        } catch (IOException e) { if (running) error("", e); }
        finally { running = false; }
    }
    private void handle(Socket socket) {
        try (socket;
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {
            if (!TransferProtocol.VERSION.equals(in.readUTF())) throw new IOException("Phiên bản giao thức không tương thích");
            String command = in.readUTF();
            switch (command) {
                case "PUSH" -> receive(socket, in, out);
                case "SEARCH" -> {
                    String keyword = in.readUTF();
                    var matches = registry == null ? java.util.List.<FileManifest>of() : registry.search(keyword);
                    out.writeUTF("READY"); out.writeInt(matches.size());
                    for (FileManifest manifest : matches) manifest.write(out);
                    out.flush();
                }
                case "CHUNK" -> {
                    String id = in.readUTF(); int index = in.readInt();
                    try {
                        if (registry == null) throw new IOException("Chưa chia sẻ file");
                        FileManifest manifest = registry.manifest(id);
                        byte[] bytes = registry.chunk(id, index);
                        String hash = HashUtils.calculateSHA1(bytes);
                        if (!hash.equals(manifest.chunkHashes().get(index))) throw new IOException("File nguồn đã thay đổi");
                        out.writeUTF("READY"); out.writeInt(index); out.writeInt(bytes.length); out.writeUTF(hash); out.write(bytes);
                    } catch (IOException | IllegalArgumentException e) { out.writeUTF("ERROR: " + e.getMessage()); }
                    out.flush();
                }
                case "MESSAGE" -> {
                    String name = in.readUTF(), text = in.readUTF();
                    if (text.isBlank()) throw new IOException("Tin nhắn trống");
                    messageListener.accept(name + " (" + socket.getInetAddress().getHostAddress() + ")", text);
                    out.writeUTF("SUCCESS"); out.flush();
                }
                default -> { out.writeUTF("ERROR: Lệnh không hợp lệ"); out.flush(); }
            }
        } catch (IOException | RuntimeException ignored) {
            // Lỗi phiên PUSH đã được báo riêng; yêu cầu điều khiển lỗi không tạo lịch sử nhận file.
        } finally { clients.remove(socket); }
    }
    private void receive(Socket socket, DataInputStream in, DataOutputStream out) throws IOException {
        String sender = in.readUTF();
        FileManifest manifest;
        try { manifest = FileManifest.read(in); }
        catch (IOException e) { out.writeUTF("ERROR: " + e.getMessage()); out.flush(); error("", e); return; }
        synchronized (receiveLock) {
            if (currentClientSocket != null || !receiveAllowed.getAsBoolean()) {
                out.writeUTF("BUSY: Đang nhận một file khác"); out.flush(); return;
            }
            currentClientSocket = socket; currentFile = manifest.fileName(); cancelCurrent = false; paused = false;
        }
        FileReceiverListener events = listener;
        try {
            PartialFile partial = withHeartbeat(out, "PREPARING", () -> new PartialFile(manifest, saveDirectory));
            currentBytes = partial.bytesReceived();
            out.writeUTF("READY"); out.writeLong(partial.contiguousOffset()); out.flush();
            if (events != null) events.onStart(currentFile, sender + " (" + socket.getInetAddress().getHostAddress() + ")", manifest.size(), currentBytes);
            long lastBytes = currentBytes, lastTime = System.nanoTime();
            while (running) {
                int index = in.readInt();
                if (index == -1) {
                    waitUntilActive(out);
                    File saved = withHeartbeat(out, "VERIFYING", () -> partial.finish(() -> cancelCurrent || !running));
                    synchronized (out) { out.writeUTF("SUCCESS"); out.flush(); }
                    if (events != null) events.onCompleted(currentFile, saved, manifest.size());
                    return;
                }
                if (index == -2) { waitUntilActive(out); out.writeUTF("WAIT"); out.flush(); continue; }
                int length = in.readInt(); String hash = in.readUTF();
                if (index < 0 || index >= manifest.chunkCount() || length != manifest.chunkLength(index))
                    throw new IOException("Kích thước mảnh không hợp lệ");
                byte[] bytes = new byte[length]; in.readFully(bytes);
                waitUntilActive(out);
                partial.writeChunk(index, bytes, hash); currentBytes = partial.bytesReceived();
                out.writeUTF("OK"); out.flush();
                long now = System.nanoTime();
                if (now - lastTime >= 150_000_000 || currentBytes == manifest.size()) {
                    if (events != null) events.onProgress(currentFile, currentBytes, manifest.size(),
                            manifest.size() == 0 ? 100 : (int) (currentBytes * 100 / manifest.size()),
                            (currentBytes - lastBytes) / 1048576.0 / Math.max(0.001, (now - lastTime) / 1e9));
                    lastTime = now; lastBytes = currentBytes;
                }
            }
            throw new InterruptedIOException("Đã dừng nhận file");
        } catch (Exception e) {
            if (cancelCurrent || !running) {
                try { out.writeUTF("CANCELLED"); out.flush(); } catch (IOException ignored) { }
                if (events != null) events.onStopped(currentFile, currentBytes);
            }
            else {
                try { out.writeUTF("ERROR: " + e.getMessage()); out.flush(); } catch (IOException ignored) { }
                error(currentFile, e);
            }
        } finally {
            synchronized (receiveLock) { currentClientSocket = null; currentFile = ""; currentBytes = 0; paused = false; }
            if (events != null) events.onFinished();
        }
    }
    @FunctionalInterface private interface IOOperation<T> { T run() throws IOException; }
    private <T> T withHeartbeat(DataOutputStream out, String status, IOOperation<T> operation) throws IOException {
        // Khôi phục/xác minh file lớn và giải nén có thể lâu hơn thời hạn đọc socket.
        ScheduledExecutorService heartbeat = Executors.newSingleThreadScheduledExecutor();
        var beat = heartbeat.scheduleAtFixedRate(() -> {
            synchronized (out) { try { out.writeUTF(status); out.flush(); } catch (IOException ignored) { } }
        }, 2, 2, TimeUnit.SECONDS);
        try { return operation.run(); }
        finally {
            beat.cancel(false); heartbeat.shutdownNow();
            try { heartbeat.awaitTermination(1, TimeUnit.SECONDS); }
            catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
    }
    private void waitUntilActive(DataOutputStream out) throws IOException {
        synchronized (pauseLock) {
            while (paused && running && !cancelCurrent) {
                out.writeUTF("PAUSED"); out.flush();
                try { pauseLock.wait(500); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); throw new InterruptedIOException("Đã dừng nhận file"); }
            }
        }
        if (cancelCurrent || !running) throw new InterruptedIOException("Đã dừng nhận file");
    }
    public void pause() {
        if (currentClientSocket == null) return;
        paused = true; if (listener != null) listener.onPaused(currentFile, currentBytes);
    }
    public void resume() {
        boolean wasPaused = paused;
        synchronized (pauseLock) { paused = false; pauseLock.notifyAll(); }
        if (wasPaused && listener != null) listener.onResumed(currentFile, currentBytes);
    }
    public void cancelCurrentTransfer() {
        cancelCurrent = true; resume();
        // Đọc hết frame hiện tại trước khi gửi CANCELLED. Đóng socket khi còn dữ liệu
        // chưa đọc có thể tạo TCP reset, khiến máy gửi hiểu nhầm là rớt mạng và tự retry.
    }
    public synchronized void stop() {
        running = false; cancelCurrentTransfer();
        try { if (serverSocket != null) serverSocket.close(); } catch (IOException ignored) { }
        for (Socket socket : clients) close(socket);
        workers.shutdownNow();
    }
    private static void close(Socket socket) { try { socket.close(); } catch (IOException ignored) { } }
    private void error(String name, Exception e) { if (listener != null) listener.onError(name, e.getMessage(), e); }
    public static void main(String[] args) throws IOException {
        new FileReceiver(args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_PORT).start();
    }
}
