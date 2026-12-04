package com.mycompany.p2pfilesharing.network.tcp;

import com.mycompany.p2pfilesharing.model.*;
import java.io.*;
import java.net.Socket;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;

/** Nhiều worker lấy các mảnh khác nhau; mỗi mảnh có thể chuyển sang nguồn còn sống. */
public final class MultiSourceDownloader extends TransferControl implements Runnable {
    private final FileManifest manifest;
    private final List<Peer> sources;
    private final File directory;
    private final FileReceiver.FileReceiverListener listener;
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicInteger nextSource = new AtomicInteger();
    private final Set<String> usedSources = ConcurrentHashMap.newKeySet();
    private volatile long bytes;
    private volatile ExecutorService workers;
    private long lastTime, lastBytes;

    public MultiSourceDownloader(List<SharedFile> files, File directory, FileReceiver.FileReceiverListener listener) {
        if (files == null || files.isEmpty()) throw new IllegalArgumentException("Chưa có nguồn tải");
        manifest = files.get(0).manifest();
        Map<String, Peer> peers = new LinkedHashMap<>();
        for (SharedFile file : files) {
            if (manifest.sameContent(file.manifest())) peers.put(file.peer().key(), file.peer());
        }
        sources = List.copyOf(peers.values()); this.directory = directory; this.listener = listener;
    }
    public Set<String> getUsedSources() { return Set.copyOf(usedSources); }
    @Override public void pause() { super.pause(); if (running && listener != null) listener.onPaused(manifest.fileName(), bytes); }
    @Override public void resume() {
        boolean wasPaused = paused; super.resume();
        if (wasPaused && !cancelled && listener != null) listener.onResumed(manifest.fileName(), bytes);
    }
    @Override public void stop() {
        super.stop(); ExecutorService pool = workers; if (pool != null) pool.shutdownNow();
    }
    @Override public void run() {
        if (!started.compareAndSet(false, true)) return;
        running = true;
        File completedFile = null;
        Exception failure = null;
        try {
            checkCancelled();
            PartialFile partial = new PartialFile(manifest, directory);
            bytes = partial.bytesReceived(); lastBytes = bytes; lastTime = System.nanoTime();
            if (listener != null) listener.onStart(manifest.fileName(), sources.size() + " nguồn", manifest.size(), bytes);
            List<Integer> missing = partial.missingChunks();
            if (!missing.isEmpty()) {
                int count = Math.min(4, missing.size());
                workers = Executors.newFixedThreadPool(count, r -> new Thread(r, "P2P-Chunk-Download"));
                Queue<Integer> queue = new ConcurrentLinkedQueue<>(missing);
                List<Future<?>> tasks = new ArrayList<>();
                for (int worker = 0; worker < count; worker++) tasks.add(workers.submit(() -> {
                    try {
                        Integer index;
                        while ((index = queue.poll()) != null) {
                            awaitActive();
                            byte[] chunk = fetch(index);
                            checkCancelled(); partial.writeChunk(index, chunk, manifest.chunkHashes().get(index));
                            report(partial.bytesReceived());
                        }
                    } catch (IOException e) { throw new UncheckedIOException(e); }
                }));
                try { for (Future<?> task : tasks) task.get(); }
                catch (ExecutionException e) {
                    Throwable cause = e.getCause();
                    if (cause instanceof UncheckedIOException io) throw io.getCause();
                    throw new IOException("Không tải được mảnh dữ liệu", cause);
                }
            }
            awaitActive(); checkCancelled();
            completedFile = partial.finish(() -> cancelled);
        } catch (Exception e) {
            failure = e;
        } finally {
            boolean wasCancelled = cancelled;
            ExecutorService pool = workers;
            if (pool != null) {
                pool.shutdownNow();
                // Đóng các kết nối còn lại trước khi kết thúc callback/cho phép một lượt tải mới.
                super.stop();
                try { pool.awaitTermination(4, TimeUnit.SECONDS); }
                catch (InterruptedException e) { Thread.currentThread().interrupt(); }
            }
            running = false;
            if (listener != null) {
                try {
                    if (completedFile != null) listener.onCompleted(manifest.fileName(), completedFile, manifest.size());
                    else if (wasCancelled) listener.onStopped(manifest.fileName(), bytes);
                    else listener.onError(manifest.fileName(), failure == null ? "Tải thất bại" : failure.getMessage(), failure);
                } finally { listener.onFinished(); }
            }
        }
    }
    private byte[] fetch(int index) throws IOException {
        IOException failure = null;
        int start = Math.floorMod(nextSource.getAndIncrement(), sources.size());
        for (int round = 0; round < 2; round++) {
            for (int candidate = 0; candidate < sources.size(); candidate++) {
                awaitActive(); Peer peer = sources.get((start + candidate) % sources.size());
                Socket socket = null;
                try {
                    socket = track(TransferProtocol.connect(peer.getIpAddress(), peer.getTcpPort()));
                    DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                    DataInputStream in = new DataInputStream(socket.getInputStream());
                    TransferProtocol.command(out, "CHUNK"); out.writeUTF(manifest.id()); out.writeInt(index); out.flush();
                    TransferProtocol.requireReady(in);
                    int actualIndex = in.readInt(), length = in.readInt(); String hash = in.readUTF();
                    if (actualIndex != index || length != manifest.chunkLength(index)
                            || !hash.equals(manifest.chunkHashes().get(index))) throw new IOException("Metadata mảnh không khớp");
                    byte[] bytes = new byte[length]; in.readFully(bytes);
                    if (!hash.equals(com.mycompany.p2pfilesharing.utils.HashUtils.calculateSHA1(bytes)))
                        throw new IOException("Mảnh dữ liệu bị lỗi");
                    usedSources.add(peer.key()); return bytes;
                } catch (IOException e) { failure = e; checkCancelled(); }
                finally { if (socket != null) release(socket); }
            }
        }
        throw new IOException("Tất cả nguồn tải đều lỗi. Tiến độ đã được lưu; có thể tải lại để tiếp tục.", failure);
    }
    private synchronized void report(long received) {
        bytes = Math.max(bytes, received);
        long now = System.nanoTime();
        if (now - lastTime >= 150_000_000 || bytes == manifest.size()) {
            if (listener != null) listener.onProgress(manifest.fileName(), bytes, manifest.size(),
                    manifest.size() == 0 ? 100 : (int) (bytes * 100 / manifest.size()),
                    Math.max(0, bytes - lastBytes) / 1048576.0 / Math.max(0.001, (now - lastTime) / 1e9));
            lastTime = now; lastBytes = bytes;
        }
    }
}
