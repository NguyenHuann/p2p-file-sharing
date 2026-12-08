package com.mycompany.p2pfilesharing.network.tcp;

import com.mycompany.p2pfilesharing.model.FileManifest;
import com.mycompany.p2pfilesharing.utils.HashUtils;
import com.mycompany.p2pfilesharing.utils.ZipUtils;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.RandomAccessFile;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.function.BiConsumer;
import java.util.function.BooleanSupplier;

/**
 * TCP Server lắng nghe kết nối ngang hàng (P2P/SIMPLE).
 * Xử lý 4 lệnh: PUSH (nhận file có resume theo offset), SEARCH (tìm file),
 * CHUNK (cấp mảnh cho tải đa nguồn) và MESSAGE (nhận tin nhắn).
 */
public class FileReceiver implements Runnable {

    public static final String PROTOCOL_VERSION = "P2P/SIMPLE";
    public static final int DEFAULT_PORT = 9000;
    public static final int CHUNK_SIZE = FileManifest.CHUNK_SIZE;
    public static final int CONNECT_TIMEOUT = 5_000;
    public static final int READ_TIMEOUT = 30_000;
    public static final int FINALIZE_TIMEOUT = 120_000;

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
    private volatile boolean running;
    private volatile boolean paused;
    private volatile boolean cancelCurrent;
    private volatile ServerSocket serverSocket;
    private volatile Socket currentClientSocket;
    private volatile String currentFile = "";
    private volatile long currentBytes;
    private volatile FileReceiverListener listener;

    private Thread serverThread;
    private final Object receiveLock = new Object();
    private final Object pauseLock = new Object();
    private final Set<Socket> activeClients = ConcurrentHashMap.newKeySet();
    private final ExecutorService workers = Executors.newCachedThreadPool(r -> new Thread(r, "P2P-TCP-Client"));

    private SharedFileRegistry registry;
    private BiConsumer<String, String> messageListener = (peer, text) -> { };
    private BooleanSupplier receiveAllowed = () -> true;

    public FileReceiver() {
        this(DEFAULT_PORT);
    }

    public FileReceiver(int port) {
        this(port, new File("./received_files"), null);
    }

    public FileReceiver(int port, File directory) {
        this(port, directory, null);
    }

    public FileReceiver(int port, File directory, FileReceiverListener listener) {
        this.requestedPort = port;
        this.port = port;
        this.saveDirectory = directory;
        this.listener = listener;
    }

    public void setListener(FileReceiverListener listener) {
        this.listener = listener;
    }

    public void setRegistry(SharedFileRegistry registry) {
        this.registry = registry;
    }

    public void setMessageListener(BiConsumer<String, String> listener) {
        this.messageListener = listener != null ? listener : (peer, text) -> { };
    }

    public void setReceiveAllowed(BooleanSupplier allowed) {
        this.receiveAllowed = allowed != null ? allowed : () -> true;
    }

    public void setSaveDirectory(File folder) {
        this.saveDirectory = folder;
    }

    public File getSaveDirectory() {
        return saveDirectory;
    }

    public int getPort() {
        return port;
    }

    public boolean isRunning() {
        return running;
    }

    public boolean isReceiving() {
        return currentClientSocket != null;
    }

    public boolean isPaused() {
        return paused;
    }

    /** Mở socket TCP tới máy ngang hàng với thời gian chờ mặc định. */
    public static Socket connect(String ip, int port) throws IOException {
        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(ip, port), CONNECT_TIMEOUT);
            socket.setSoTimeout(READ_TIMEOUT);
            return socket;
        } catch (IOException | RuntimeException e) {
            closeQuietly(socket);
            throw e;
        }
    }

    /** Ghi phiên bản giao thức và tên lệnh mở đầu phiên TCP. */
    public static void sendCommand(DataOutputStream out, String command) throws IOException {
        out.writeUTF(PROTOCOL_VERSION);
        out.writeUTF(command);
    }

    public synchronized void start() throws IOException {
        if (running) {
            return;
        }
        if (workers.isShutdown()) {
            throw new IOException("Dịch vụ đã đóng; hãy tạo dịch vụ nhận mới");
        }
        serverSocket = new ServerSocket(requestedPort);
        port = serverSocket.getLocalPort();
        running = true;
        serverThread = new Thread(this, "P2P-TCP-Server");
        serverThread.start();
    }

    @Override
    public void run() {
        if (!running) {
            if (serverSocket != null) {
                return;
            }
            try {
                start();
            } catch (IOException e) {
                notifyError("", e);
            }
            return;
        }

        try {
            while (running) {
                Socket client = serverSocket.accept();
                activeClients.add(client);
                client.setSoTimeout(READ_TIMEOUT);
                try {
                    workers.execute(() -> handleClient(client));
                } catch (RejectedExecutionException e) {
                    activeClients.remove(client);
                    closeQuietly(client);
                }
            }
        } catch (IOException e) {
            if (running) {
                notifyError("", e);
            }
        } finally {
            running = false;
        }
    }

    private void handleClient(Socket socket) {
        try (socket;
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()))) {
            String version = in.readUTF();
            if (!PROTOCOL_VERSION.equals(version)) {
                out.writeUTF("ERROR: Phiên bản giao thức không tương thích");
                out.flush();
                return;
            }

            String command = in.readUTF();
            switch (command) {
                case "PUSH" -> receiveFile(socket, in, out);
                case "SEARCH" -> handleSearch(in, out);
                case "CHUNK" -> handleChunk(in, out);
                case "MESSAGE" -> handleMessage(socket, in, out);
                default -> {
                    out.writeUTF("ERROR: Lệnh không hợp lệ");
                    out.flush();
                }
            }
        } catch (IOException | RuntimeException ignored) {
            // Lỗi phiên PUSH đã được báo qua listener bên trong receiveFile.
        } finally {
            activeClients.remove(socket);
        }
    }

    private void handleSearch(DataInputStream in, DataOutputStream out) throws IOException {
        String keyword = in.readUTF();
        List<FileManifest> matches = registry == null ? List.of() : registry.search(keyword);
        out.writeUTF("READY");
        out.writeInt(matches.size());
        for (FileManifest manifest : matches) {
            manifest.write(out);
        }
        out.flush();
    }

    private void handleChunk(DataInputStream in, DataOutputStream out) throws IOException {
        String fileId = in.readUTF();
        int index = in.readInt();
        try {
            if (registry == null) {
                throw new IOException("Chưa chia sẻ file");
            }
            FileManifest manifest = registry.manifest(fileId);
            byte[] bytes = registry.chunk(fileId, index);
            String hash = HashUtils.calculateSHA1(bytes);
            if (!hash.equals(manifest.chunkHashes().get(index))) {
                throw new IOException("File nguồn đã thay đổi");
            }
            out.writeUTF("READY");
            out.writeInt(index);
            out.writeInt(bytes.length);
            out.writeUTF(hash);
            out.write(bytes);
        } catch (IOException | IllegalArgumentException e) {
            out.writeUTF("ERROR: " + e.getMessage());
        }
        out.flush();
    }

    private void handleMessage(Socket socket, DataInputStream in, DataOutputStream out) throws IOException {
        String senderName = in.readUTF();
        String text = in.readUTF();
        if (text.isBlank()) {
            out.writeUTF("ERROR: Tin nhắn trống");
            out.flush();
            return;
        }
        messageListener.accept(senderName + " (" + socket.getInetAddress().getHostAddress() + ")", text);
        out.writeUTF("SUCCESS");
        out.flush();
    }

    /**
     * Nhận một file qua lệnh PUSH:
     * 1. Đọc metadata và kiểm tra file tạm .part / .offset để xác định vị trí tiếp tục.
     * 2. Nhận từng mảnh 64 KB, kiểm tra SHA-1 mảnh và ghi bằng RandomAccessFile.
     * 3. Đủ dung lượng thì kiểm tra SHA-1 toàn file và giải nén nếu là thư mục.
     */
    private void receiveFile(Socket socket, DataInputStream in, DataOutputStream out) throws IOException {
        String senderName = in.readUTF();
        String fileName;
        long size;
        String sha1;
        String folderName;
        try {
            fileName = in.readUTF();
            size = in.readLong();
            sha1 = in.readUTF();
            folderName = in.readUTF();
            FileManifest.validateName(fileName);
            if (size < 0 || !FileManifest.validHash(sha1)) {
                throw new IllegalArgumentException("Metadata file không hợp lệ");
            }
            if (!folderName.isEmpty()) {
                FileManifest.validateName(folderName);
            }
        } catch (IOException | IllegalArgumentException e) {
            sendText(out, "ERROR: " + e.getMessage());
            notifyError("", e);
            return;
        }

        synchronized (receiveLock) {
            if (currentClientSocket != null || !receiveAllowed.getAsBoolean()) {
                sendText(out, "BUSY: Đang nhận một file khác");
                return;
            }
            currentClientSocket = socket;
            currentFile = fileName;
            cancelCurrent = false;
            paused = false;
        }

        FileReceiverListener events = listener;
        try {
            Path partialsDir = ensurePartialsDir(saveDirectory);
            String key = partialKey(fileName, size, sha1);
            Path partFile = partialsDir.resolve(key + ".part");
            Path offsetFile = partialsDir.resolve(key + ".offset");

            long offset = resolveResumeOffset(partFile, offsetFile, fileName, size, sha1, folderName);
            currentBytes = offset;

            out.writeUTF("READY");
            out.writeLong(offset);
            out.flush();

            if (events != null) {
                events.onStart(fileName, senderName + " (" + socket.getInetAddress().getHostAddress() + ")", size, offset);
            }

            boolean completed = receiveChunks(in, out, partFile, offsetFile, fileName, size, sha1, folderName, events);
            if (!completed) {
                sendText(out, "CANCELLED");
                if (events != null) {
                    events.onStopped(fileName, currentBytes);
                }
                return;
            }

            if (currentBytes != size) {
                throw new IOException("Chưa nhận đủ dữ liệu file");
            }
            File saved = finalizeReceivedFile(
                    partFile, offsetFile, saveDirectory, fileName, size, sha1, folderName,
                    () -> cancelCurrent || !running
            );
            sendText(out, "SUCCESS");
            if (events != null) {
                events.onCompleted(fileName, saved, size);
            }
        } catch (Exception e) {
            if (cancelCurrent || !running) {
                sendText(out, "CANCELLED");
                if (events != null) {
                    events.onStopped(fileName, currentBytes);
                }
            } else {
                sendText(out, "ERROR: " + e.getMessage());
                notifyError(fileName, e);
            }
        } finally {
            synchronized (receiveLock) {
                currentClientSocket = null;
                currentFile = "";
                currentBytes = 0;
                paused = false;
            }
            if (events != null) {
                events.onFinished();
            }
        }
    }

    private boolean receiveChunks(
            DataInputStream in,
            DataOutputStream out,
            Path partFile,
            Path offsetFile,
            String fileName,
            long size,
            String sha1,
            String folderName,
            FileReceiverListener events
    ) throws IOException {
        long lastBytes = currentBytes;
        long lastTime = System.nanoTime();

        try (RandomAccessFile raf = new RandomAccessFile(partFile.toFile(), "rw")) {
            while (running) {
                int index = in.readInt();
                if (index == -1) {
                    return waitUntilActive(out);
                }
                if (index == -2) {
                    if (!waitUntilActive(out)) {
                        return false;
                    }
                    out.writeUTF("WAIT");
                    out.flush();
                    continue;
                }

                int expectedIndex = (int) (currentBytes / CHUNK_SIZE);
                int expectedLength = (int) Math.min(CHUNK_SIZE, size - currentBytes);
                int length = in.readInt();
                String chunkHash = in.readUTF();
                if (index != expectedIndex || length <= 0 || length != expectedLength || !FileManifest.validHash(chunkHash)) {
                    throw new IOException("Thông tin mảnh dữ liệu không hợp lệ");
                }

                byte[] bytes = new byte[length];
                in.readFully(bytes);
                if (!HashUtils.checkIntegrity(chunkHash, HashUtils.calculateSHA1(bytes))) {
                    throw new IOException("Mã băm mảnh dữ liệu không khớp");
                }

                if (!waitUntilActive(out)) {
                    return false;
                }

                raf.seek(currentBytes);
                raf.write(bytes);
                currentBytes += length;
                writeSavedOffset(offsetFile, fileName, size, sha1, folderName, currentBytes);

                sendText(out, "OK");

                long now = System.nanoTime();
                if (now - lastTime >= 150_000_000L || currentBytes == size) {
                    if (events != null) {
                        int percent = size == 0 ? 100 : (int) (currentBytes * 100 / size);
                        double speed = (currentBytes - lastBytes) / 1_048_576.0 / Math.max(0.001, (now - lastTime) / 1e9);
                        events.onProgress(fileName, currentBytes, size, percent, speed);
                    }
                    lastTime = now;
                    lastBytes = currentBytes;
                }
            }
            return false;
        }
    }

    private boolean waitUntilActive(DataOutputStream out) throws IOException {
        synchronized (pauseLock) {
            while (paused && running && !cancelCurrent) {
                out.writeUTF("PAUSED");
                out.flush();
                try {
                    pauseLock.wait(500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException("Đã dừng nhận file");
                }
            }
        }
        return running && !cancelCurrent;
    }

    public void pause() {
        if (currentClientSocket == null) {
            return;
        }
        paused = true;
        if (listener != null) {
            listener.onPaused(currentFile, currentBytes);
        }
    }

    public void resume() {
        boolean wasPaused = paused;
        synchronized (pauseLock) {
            paused = false;
            pauseLock.notifyAll();
        }
        if (wasPaused && listener != null) {
            listener.onResumed(currentFile, currentBytes);
        }
    }

    /** Hủy lượt nhận hiện tại mà không đóng ServerSocket của ứng dụng. */
    public void cancelCurrentTransfer() {
        cancelCurrent = true;
        resume();
    }

    public synchronized void stop() {
        running = false;
        cancelCurrentTransfer();
        if (serverSocket != null) {
            try {
                serverSocket.close();
            } catch (IOException ignored) {
            }
        }
        for (Socket socket : activeClients) {
            closeQuietly(socket);
        }
        workers.shutdownNow();
    }

    // -------------------------------------------------------------------------
    // Quản lý file tạm (.part / .offset) và hoàn tất file dùng chung
    // -------------------------------------------------------------------------

    static Path ensurePartialsDir(File saveDirectory) throws IOException {
        Path root = saveDirectory.toPath().toAbsolutePath().normalize();
        Files.createDirectories(root);
        Path partials = root.resolve(".p2p-partials");
        Files.createDirectories(partials);
        return partials;
    }

    static String partialKey(String fileName, long size, String sha1) {
        return sha1 + "-" + size + "-" + HashUtils.calculateStringHash(fileName, "SHA-1");
    }

    private static long resolveResumeOffset(
            Path partFile,
            Path offsetFile,
            String fileName,
            long size,
            String sha1,
            String folderName
    ) throws IOException {
        if (Files.isRegularFile(partFile) && Files.isRegularFile(offsetFile)) {
            try (DataInputStream in = new DataInputStream(Files.newInputStream(offsetFile))) {
                String savedName = in.readUTF();
                long savedSize = in.readLong();
                String savedSha1 = in.readUTF();
                String savedFolder = in.readUTF();
                long savedOffset = in.readLong();
                boolean validMetadata = savedName.equals(fileName)
                        && savedSize == size
                        && savedSha1.equals(sha1)
                        && savedFolder.equals(folderName);
                boolean validRange = savedOffset >= 0
                        && savedOffset <= size
                        && (savedOffset == size || savedOffset % CHUNK_SIZE == 0);
                if (validMetadata && validRange && Files.size(partFile) == savedOffset) {
                    return savedOffset;
                }
            } catch (IOException | RuntimeException ignored) {
                // Nếu file .offset lỗi thì bắt đầu lại từ 0 bên dưới.
            }
        }

        try (RandomAccessFile raf = new RandomAccessFile(partFile.toFile(), "rw")) {
            raf.setLength(0);
        }
        writeSavedOffset(offsetFile, fileName, size, sha1, folderName, 0);
        return 0;
    }

    private static void writeSavedOffset(
            Path offsetFile,
            String fileName,
            long size,
            String sha1,
            String folderName,
            long offset
    ) throws IOException {
        try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(offsetFile))) {
            out.writeUTF(fileName);
            out.writeLong(size);
            out.writeUTF(sha1);
            out.writeUTF(folderName);
            out.writeLong(offset);
        }
    }

    /**
     * Kiểm tra SHA-1 toàn file tạm, giải nén (nếu là thư mục) và chuyển ra thư mục nhận
     * sao cho không ghi đè file có sẵn khác nội dung.
     */
    static File finalizeReceivedFile(
            Path partFile,
            Path offsetFile,
            File saveDirectory,
            String fileName,
            long size,
            String expectedSha1,
            String folderName,
            BooleanSupplier cancelled
    ) throws IOException {
        checkNotCancelled(cancelled);
        if (Files.size(partFile) != size || !HashUtils.verifyFileIntegrity(partFile.toFile(), expectedSha1, "SHA-1")) {
            Files.deleteIfExists(partFile);
            if (offsetFile != null) {
                Files.deleteIfExists(offsetFile);
            }
            throw new IOException("Mã băm toàn file không khớp");
        }
        checkNotCancelled(cancelled);

        Path root = saveDirectory.toPath().toAbsolutePath().normalize();
        Files.createDirectories(root);

        Path target;
        if (folderName != null && !folderName.isEmpty()) {
            Path staging = Files.createTempDirectory(partFile.getParent(), "extract-");
            try {
                ZipUtils.unzip(partFile.toFile(), staging.toFile());
                Path folder = staging.resolve(folderName);
                if (!Files.isDirectory(folder)) {
                    throw new IOException("ZIP không chứa thư mục đã khai báo");
                }
                try (var entries = Files.list(staging)) {
                    if (entries.count() != 1) {
                        throw new IOException("ZIP có nội dung ngoài thư mục đã khai báo");
                    }
                }
                target = availableName(root.resolve(folderName));
                checkNotCancelled(cancelled);
                movePath(folder, target);
                Files.deleteIfExists(partFile);
            } finally {
                deleteTree(staging);
            }
        } else {
            target = root.resolve(fileName);
            if (Files.isRegularFile(target) && HashUtils.verifyFileIntegrity(target.toFile(), expectedSha1, "SHA-1")) {
                checkNotCancelled(cancelled);
                Files.deleteIfExists(partFile);
            } else {
                target = availableName(target);
                movePath(partFile, target);
            }
        }

        if (offsetFile != null) {
            Files.deleteIfExists(offsetFile);
        }
        return target.toFile();
    }

    private static void checkNotCancelled(BooleanSupplier cancelled) throws InterruptedIOException {
        if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("Đã hủy truyền tải");
        }
    }

    private static Path availableName(Path target) {
        if (!Files.exists(target)) {
            return target;
        }
        String name = target.getFileName().toString();
        int dot = name.lastIndexOf('.');
        String base = dot > 0 ? name.substring(0, dot) : name;
        String extension = dot > 0 ? name.substring(dot) : "";
        for (int n = 1; ; n++) {
            Path candidate = target.resolveSibling(base + " (" + n + ")" + extension);
            if (!Files.exists(candidate)) {
                return candidate;
            }
        }
    }

    private static void movePath(Path source, Path target) throws IOException {
        try {
            Files.move(source, target);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    static void deleteTree(Path root) throws IOException {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (var paths = Files.walk(root)) {
            for (Path entry : paths.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(entry);
            }
        }
    }

    private static void sendText(DataOutputStream out, String text) {
        try {
            out.writeUTF(text);
            out.flush();
        } catch (IOException ignored) {
        }
    }

    static void closeQuietly(Socket socket) {
        if (socket != null) {
            try {
                socket.close();
            } catch (IOException ignored) {
            }
        }
    }

    private void notifyError(String name, Exception e) {
        if (listener != null) {
            listener.onError(name, e.getMessage(), e);
        }
    }

    public static void main(String[] args) throws IOException {
        int port = args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_PORT;
        new FileReceiver(port).start();
    }
}
