package com.mycompany.p2pfilesharing.network.tcp;

import com.mycompany.p2pfilesharing.model.FileManifest;
import com.mycompany.p2pfilesharing.model.Peer;
import com.mycompany.p2pfilesharing.model.SharedFile;
import com.mycompany.p2pfilesharing.utils.HashUtils;
import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Tải phân tán đa nguồn (Hoàng kết hợp với mảnh 64 KB và SHA-1 của Huân):
 * Chia chỉ số các mảnh vào hàng đợi, dùng tối đa 4 luồng gọi lệnh CHUNK
 * luân phiên từ nhiều máy, kiểm tra SHA-1 rồi ghi vào RandomAccessFile.
 */
public final class MultiSourceDownloader implements Runnable {

    private static final int MAX_WORKERS = 4;

    private final FileManifest manifest;
    private final List<Peer> sources;
    private final File directory;
    private final FileReceiver.FileReceiverListener listener;

    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicInteger nextSource = new AtomicInteger();
    private final AtomicLong downloadedBytes = new AtomicLong();
    private final Set<String> usedSources = ConcurrentHashMap.newKeySet();
    private final Set<Socket> openSockets = ConcurrentHashMap.newKeySet();

    private final Object pauseLock = new Object();
    private final Object writeLock = new Object();

    private volatile boolean running;
    private volatile boolean paused;
    private volatile boolean cancelled;
    private volatile ExecutorService workers;
    private long lastTime;
    private long lastBytes;

    public MultiSourceDownloader(
            List<SharedFile> files,
            File directory,
            FileReceiver.FileReceiverListener listener
    ) {
        if (files == null || files.isEmpty()) {
            throw new IllegalArgumentException("Chưa có nguồn tải");
        }
        this.manifest = files.get(0).manifest();
        Map<String, Peer> distinctPeers = new LinkedHashMap<>();
        for (SharedFile file : files) {
            if (manifest.sameContent(file.manifest())) {
                distinctPeers.put(file.peer().key(), file.peer());
            }
        }
        this.sources = List.copyOf(distinctPeers.values());
        this.directory = directory;
        this.listener = listener;
    }

    public Set<String> getUsedSources() {
        return Set.copyOf(usedSources);
    }

    public boolean isPaused() {
        return paused;
    }

    public void pause() {
        if (running) {
            paused = true;
            if (listener != null) {
                listener.onPaused(manifest.fileName(), downloadedBytes.get());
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
            listener.onResumed(manifest.fileName(), downloadedBytes.get());
        }
    }

    public void stop() {
        cancelled = true;
        resume();
        for (Socket socket : openSockets) {
            FileReceiver.closeQuietly(socket);
        }
        ExecutorService pool = workers;
        if (pool != null) {
            pool.shutdownNow();
        }
    }

    @Override
    public void run() {
        if (!started.compareAndSet(false, true)) {
            return;
        }
        running = true;
        File completedFile = null;
        Exception failure = null;
        Path partFile = null;

        try {
            awaitActive();
            Path partialsDir = FileReceiver.ensurePartialsDir(directory);
            String key = FileReceiver.partialKey(manifest.fileName(), manifest.size(), manifest.sha1());
            partFile = partialsDir.resolve("multi-" + key + ".part");

            lastBytes = 0;
            lastTime = System.nanoTime();
            if (listener != null) {
                listener.onStart(manifest.fileName(), sources.size() + " nguồn", manifest.size(), 0);
            }

            downloadAllChunks(partFile);

            awaitActive();
            completedFile = FileReceiver.finalizeReceivedFile(
                    partFile, null, directory,
                    manifest.fileName(), manifest.size(), manifest.sha1(), manifest.folderName(),
                    () -> cancelled
            );
        } catch (Exception e) {
            failure = e;
        } finally {
            ExecutorService pool = workers;
            if (pool != null) {
                pool.shutdownNow();
                for (Socket socket : openSockets) {
                    FileReceiver.closeQuietly(socket);
                }
                try {
                    pool.awaitTermination(4, TimeUnit.SECONDS);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                }
            }
            if (completedFile == null && partFile != null) {
                try {
                    Files.deleteIfExists(partFile);
                } catch (IOException ignored) {
                }
            }
            running = false;
            if (listener != null) {
                try {
                    if (completedFile != null) {
                        listener.onCompleted(manifest.fileName(), completedFile, manifest.size());
                    } else if (cancelled) {
                        listener.onStopped(manifest.fileName(), downloadedBytes.get());
                    } else {
                        String message = failure == null ? "Tải thất bại" : failure.getMessage();
                        listener.onError(manifest.fileName(), message, failure);
                    }
                } finally {
                    listener.onFinished();
                }
            }
        }
    }

    private void downloadAllChunks(Path partFile) throws IOException {
        int totalChunks = manifest.chunkCount();
        try (RandomAccessFile raf = new RandomAccessFile(partFile.toFile(), "rw")) {
            raf.setLength(manifest.size());
            if (totalChunks == 0) {
                return;
            }

            Queue<Integer> queue = new ConcurrentLinkedQueue<>();
            for (int i = 0; i < totalChunks; i++) {
                queue.add(i);
            }

            int threadCount = Math.min(MAX_WORKERS, totalChunks);
            workers = Executors.newFixedThreadPool(threadCount, r -> new Thread(r, "P2P-Chunk-Download"));
            List<Future<?>> tasks = new ArrayList<>(threadCount);

            for (int w = 0; w < threadCount; w++) {
                tasks.add(workers.submit(() -> {
                    try {
                        Integer index;
                        while ((index = queue.poll()) != null) {
                            awaitActive();
                            byte[] chunk = fetchChunk(index);
                            synchronized (writeLock) {
                                if (cancelled) {
                                    throw new InterruptedIOException("Đã hủy tải file");
                                }
                                raf.seek((long) index * manifest.chunkSize());
                                raf.write(chunk);
                            }
                            reportProgress(downloadedBytes.addAndGet(chunk.length));
                        }
                    } catch (IOException e) {
                        throw new UncheckedIOException(e);
                    }
                }));
            }

            try {
                for (Future<?> task : tasks) {
                    task.get();
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new InterruptedIOException("Đã hủy tải file");
            } catch (ExecutionException e) {
                Throwable cause = e.getCause();
                if (cause instanceof UncheckedIOException io) {
                    throw io.getCause();
                }
                throw new IOException("Không tải được mảnh dữ liệu", cause);
            }
        }
    }

    private byte[] fetchChunk(int index) throws IOException {
        IOException lastError = null;
        int start = Math.floorMod(nextSource.getAndIncrement(), sources.size());

        for (int round = 0; round < 2; round++) {
            for (int step = 0; step < sources.size(); step++) {
                awaitActive();
                Peer peer = sources.get((start + step) % sources.size());
                Socket socket = null;
                try {
                    socket = FileReceiver.connect(peer.getIpAddress(), peer.getTcpPort());
                    openSockets.add(socket);
                    if (cancelled) {
                        throw new InterruptedIOException("Đã hủy tải file");
                    }

                    DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream()));
                    DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));

                    FileReceiver.sendCommand(out, "CHUNK");
                    out.writeUTF(manifest.id());
                    out.writeInt(index);
                    out.flush();

                    String status = in.readUTF();
                    if (!"READY".equals(status)) {
                        throw new IOException("Peer trả về: " + status);
                    }

                    int actualIndex = in.readInt();
                    int length = in.readInt();
                    String chunkHash = in.readUTF();
                    if (actualIndex != index
                            || length != manifest.chunkLength(index)
                            || !chunkHash.equals(manifest.chunkHashes().get(index))) {
                        throw new IOException("Metadata mảnh không khớp");
                    }

                    byte[] bytes = new byte[length];
                    in.readFully(bytes);
                    if (!HashUtils.checkIntegrity(chunkHash, HashUtils.calculateSHA1(bytes))) {
                        throw new IOException("Mảnh dữ liệu bị lỗi");
                    }

                    usedSources.add(peer.key());
                    return bytes;
                } catch (IOException e) {
                    lastError = e;
                    if (cancelled || Thread.currentThread().isInterrupted()) {
                        throw new InterruptedIOException("Đã hủy tải file");
                    }
                } finally {
                    if (socket != null) {
                        openSockets.remove(socket);
                        FileReceiver.closeQuietly(socket);
                    }
                }
            }
        }
        throw new IOException("Tất cả nguồn tải đều lỗi; hãy thử tải lại.", lastError);
    }

    private void awaitActive() throws IOException {
        synchronized (pauseLock) {
            while (paused && !cancelled) {
                try {
                    pauseLock.wait(500);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    throw new InterruptedIOException("Đã hủy tải file");
                }
            }
        }
        if (cancelled || Thread.currentThread().isInterrupted()) {
            throw new InterruptedIOException("Đã hủy tải file");
        }
    }

    private synchronized void reportProgress(long received) {
        long now = System.nanoTime();
        if (now - lastTime >= 150_000_000L || received == manifest.size()) {
            if (listener != null) {
                int percent = manifest.size() == 0 ? 100 : (int) (received * 100 / manifest.size());
                double speed = Math.max(0, received - lastBytes) / 1_048_576.0 / Math.max(0.001, (now - lastTime) / 1e9);
                listener.onProgress(manifest.fileName(), received, manifest.size(), percent, speed);
            }
            lastTime = now;
            lastBytes = received;
        }
    }
}
