package com.mycompany.p2pfilesharing;

import com.mycompany.p2pfilesharing.model.*;
import com.mycompany.p2pfilesharing.network.tcp.*;
import com.mycompany.p2pfilesharing.utils.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.io.TempDir;
import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.*;
import java.util.function.BooleanSupplier;
import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class TransferIntegrationTest {
    @TempDir Path temp;
    final List<AutoCloseable> resources = new ArrayList<>();
    @AfterEach void close() throws Exception { for (AutoCloseable resource : resources.reversed()) resource.close(); }
    Path data(String name, int size) throws IOException {
        Path file = temp.resolve(name); Files.createDirectories(file.getParent());
        byte[] bytes = new byte[size]; new Random(42).nextBytes(bytes); Files.write(file, bytes); return file;
    }
    static void until(BooleanSupplier condition) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > end) fail("Điều kiện không đạt trong thời gian chờ");
            Thread.sleep(10);
        }
    }
    static class Events implements FileReceiver.FileReceiverListener {
        final AtomicInteger complete = new AtomicInteger(), errors = new AtomicInteger(), stopped = new AtomicInteger();
        final CountDownLatch finished = new CountDownLatch(1);
        volatile File saved; volatile long offset; volatile String error;
        public void onStart(String n, String p, long total, long offset) { this.offset = offset; }
        public void onCompleted(String n, File f, long total) { saved = f; complete.incrementAndGet(); }
        public void onError(String n, String message, Exception e) { error = message; errors.incrementAndGet(); }
        public void onStopped(String n, long bytes) { stopped.incrementAndGet(); }
        public void onFinished() { finished.countDown(); }
        void await() throws InterruptedException { assertTrue(finished.await(8, TimeUnit.SECONDS)); }
    }
    static class Sent implements FileSender.FileSenderListener {
        volatile long offset; volatile String error; volatile boolean complete;
        final AtomicInteger retries = new AtomicInteger();
        public void onStart(String n, long size, long offset) { this.offset = offset; }
        public void onCompleted(String n, long size) { complete = true; }
        public void onError(String n, String message, Exception e) { error = message; }
        public void onRetrying(String n, int attempt, String reason) { retries.incrementAndGet(); }
    }
    FileReceiver server(String folder, Events events) throws IOException {
        FileReceiver receiver = new FileReceiver(0, temp.resolve(folder).toFile(), events); receiver.start();
        resources.add(receiver::stop); return receiver;
    }
    Sent send(FileReceiver receiver, Path source) throws Exception {
        until(() -> !receiver.isReceiving());
        Sent sent = new Sent(); new FileSender("127.0.0.1", receiver.getPort(), source.toFile(), "test", sent).run();
        assertTrue(sent.complete, sent.error); assertNull(sent.error); return sent;
    }
    static class Push implements AutoCloseable {
        final Socket socket; final DataInputStream in; final DataOutputStream out; final FileManifest manifest; final long offset;
        Push(int port, FileManifest manifest) throws IOException {
            this.manifest = manifest; socket = TransferProtocol.connect("127.0.0.1", port);
            in = new DataInputStream(socket.getInputStream()); out = new DataOutputStream(socket.getOutputStream());
            TransferProtocol.command(out, "PUSH"); out.writeUTF("raw-test"); manifest.write(out); out.flush();
            TransferProtocol.requireReady(in); offset = in.readLong();
        }
        void chunk(int index, byte[] bytes) throws IOException {
            out.writeInt(index); out.writeInt(bytes.length); out.writeUTF(manifest.chunkHashes().get(index)); out.write(bytes); out.flush();
        }
        String reply() throws IOException { String value; do { value = in.readUTF(); } while (value.equals("PAUSED") || value.equals("VERIFYING")); return value; }
        public void close() throws IOException { socket.close(); }
    }

    @Test void transfersBinaryAndEmptyFile() throws Exception {
        for (int size : new int[]{0, 1_048_699}) {
            Events events = new Events(); FileReceiver receiver = server("received-" + size, events);
            Path source = data("source-" + size + ".bin", size); send(receiver, source); events.await();
            assertEquals(1, events.complete.get()); assertEquals(0, events.errors.get());
            assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
        }
    }
    @Test void rejectsCorruptChunkWithoutReportingCompletion() throws Exception {
        Path source = data("chunk.bin", 100); FileManifest manifest = FileManifest.create(source.toFile());
        Events events = new Events(); FileReceiver receiver = server("corrupt-chunk", events);
        try (Push push = new Push(receiver.getPort(), manifest)) {
            byte[] bytes = Files.readAllBytes(source); bytes[0] ^= 1;
            push.chunk(0, bytes); assertTrue(push.reply().startsWith("ERROR"));
        }
        events.await(); assertEquals(0, events.complete.get()); assertEquals(1, events.errors.get());
        assertFalse(Files.exists(temp.resolve("corrupt-chunk/chunk.bin")));
        assertEquals(0, new PartialFile(manifest, receiver.getSaveDirectory()).bytesReceived());
    }
    @Test void rejectsWholeFileHashMismatch() throws Exception {
        Path source = data("whole.bin", 100); FileManifest original = FileManifest.create(source.toFile());
        FileManifest wrong = new FileManifest(original.fileName(), original.size(), "0".repeat(40), original.chunkSize(), original.chunkHashes(), "");
        Events events = new Events(); FileReceiver receiver = server("bad-whole", events);
        try (Push push = new Push(receiver.getPort(), wrong)) {
            push.chunk(0, Files.readAllBytes(source)); assertEquals("OK", push.reply());
            push.out.writeInt(-1); push.out.flush(); assertTrue(push.reply().startsWith("ERROR"));
        }
        events.await(); assertEquals(0, events.complete.get()); assertEquals(1, events.errors.get());
        assertFalse(Files.exists(temp.resolve("bad-whole/whole.bin")));
    }
    @Test void rejectsMissingHashInUntrustedMetadata() throws Exception {
        Events events = new Events(); FileReceiver receiver = server("empty-hash", events);
        try (Socket socket = TransferProtocol.connect("127.0.0.1", receiver.getPort())) {
            DataOutputStream out = new DataOutputStream(socket.getOutputStream()); DataInputStream in = new DataInputStream(socket.getInputStream());
            TransferProtocol.command(out, "PUSH"); out.writeUTF("raw");
            out.writeUTF("empty.bin"); out.writeLong(0); out.writeUTF(""); out.writeInt(FileManifest.CHUNK_SIZE); out.writeUTF(""); out.writeInt(0); out.flush();
            assertTrue(in.readUTF().startsWith("ERROR"));
        }
        assertEquals(0, events.complete.get()); assertFalse(Files.exists(temp.resolve("empty-hash/empty.bin")));
    }
    @Test void resumesVerifiedChunksAfterDisconnectAndServerRestart() throws Exception {
        Path source = data("resume.bin", 5 * FileManifest.CHUNK_SIZE + 7); FileManifest manifest = FileManifest.create(source.toFile());
        Events first = new Events(); FileReceiver receiver = server("resume", first);
        try (Push push = new Push(receiver.getPort(), manifest); InputStream input = Files.newInputStream(source)) {
            for (int i = 0; i < 2; i++) { push.chunk(i, input.readNBytes(FileManifest.CHUNK_SIZE)); assertEquals("OK", push.reply()); }
        }
        first.await(); receiver.stop();
        Events next = new Events(); FileReceiver restarted = server("resume", next);
        Sent sent = send(restarted, source); next.await();
        assertEquals(2L * FileManifest.CHUNK_SIZE, sent.offset);
        assertEquals(-1, Files.mismatch(source, next.saved.toPath()));
    }
    @Test void senderReconnectsAutomaticallyAfterConnectionReset() throws Exception {
        Path source = data("automatic.bin", 4 * FileManifest.CHUNK_SIZE + 19);
        Events events = new Events(); FileReceiver receiver = server("automatic", events);
        ServerSocket proxy = new ServerSocket(0); resources.add(proxy::close);
        ExecutorService forwarding = Executors.newCachedThreadPool(); resources.add(() -> { forwarding.shutdownNow(); forwarding.awaitTermination(2, TimeUnit.SECONDS); });
        AtomicInteger connections = new AtomicInteger();
        Future<?> bridge = forwarding.submit(() -> {
            try {
                try (Socket first = proxy.accept()) {
                    connections.incrementAndGet(); DataInputStream in = new DataInputStream(first.getInputStream()); DataOutputStream out = new DataOutputStream(first.getOutputStream());
                    assertEquals(TransferProtocol.VERSION, in.readUTF()); assertEquals("PUSH", in.readUTF()); in.readUTF();
                    FileManifest manifest = FileManifest.read(in); out.writeUTF("READY"); out.writeLong(0); out.flush();
                    assertEquals(0, in.readInt()); int length = in.readInt(); in.readUTF(); assertEquals(manifest.chunkLength(0), length); in.readNBytes(length);
                    first.setSoLinger(true, 0);
                }
                try (Socket client = proxy.accept(); Socket backend = TransferProtocol.connect("127.0.0.1", receiver.getPort())) {
                    connections.incrementAndGet();
                    Future<?> upload = forwarding.submit(() -> {
                        try { client.getInputStream().transferTo(backend.getOutputStream()); backend.shutdownOutput(); }
                        catch (IOException ignored) { }
                    });
                    backend.getInputStream().transferTo(client.getOutputStream()); client.shutdownOutput(); upload.get(3, TimeUnit.SECONDS);
                }
            } catch (Exception e) { throw new RuntimeException(e); }
        });
        Sent sent = new Sent(); new FileSender("127.0.0.1", proxy.getLocalPort(), source.toFile(), "test", sent).run();
        bridge.get(5, TimeUnit.SECONDS); events.await();
        assertTrue(sent.complete, sent.error); assertEquals(1, sent.retries.get()); assertEquals(2, connections.get());
        assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }
    @Test void finishingAlreadyVerifiedFileDoesNotResendShortLastChunk() throws Exception {
        Path source = data("last-chunk.bin", FileManifest.CHUNK_SIZE + 7); FileManifest manifest = FileManifest.create(source.toFile());
        File destination = temp.resolve("already-verified").toFile(); PartialFile partial = new PartialFile(manifest, destination);
        byte[] all = Files.readAllBytes(source);
        for (int index = 0; index < manifest.chunkCount(); index++) {
            int from = index * manifest.chunkSize();
            partial.writeChunk(index, Arrays.copyOfRange(all, from, from + manifest.chunkLength(index)), manifest.chunkHashes().get(index));
        }
        Events events = new Events(); FileReceiver receiver = server("already-verified", events);
        Sent sent = send(receiver, source); events.await(); assertEquals(manifest.size(), sent.offset);
        assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }
    @Test void revalidatesPartialFileAndKeepsOtherFileOfSameName() throws Exception {
        Path source = data("same.bin", 2 * FileManifest.CHUNK_SIZE + 19); FileManifest manifest = FileManifest.create(source.toFile());
        File directory = temp.resolve("same-name").toFile(); PartialFile partial = new PartialFile(manifest, directory);
        byte[] first = Arrays.copyOf(Files.readAllBytes(source), FileManifest.CHUNK_SIZE);
        partial.writeChunk(0, first, manifest.chunkHashes().get(0));
        Path part;
        try (var paths = Files.list(directory.toPath().resolve(".p2p-partials"))) { part = paths.filter(p -> p.toString().endsWith(".part")).findFirst().orElseThrow(); }
        try (RandomAccessFile file = new RandomAccessFile(part.toFile(), "rw")) { file.write(0); }
        assertEquals(0, new PartialFile(manifest, directory).bytesReceived());
        Files.writeString(directory.toPath().resolve("same.bin"), "file cũ cần giữ");
        Events events = new Events(); FileReceiver receiver = server("same-name", events); send(receiver, source); events.await();
        assertEquals("file cũ cần giữ", Files.readString(directory.toPath().resolve("same.bin")));
        assertEquals("same (1).bin", events.saved.getName()); assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }
    @Test void senderPauseResumeKeepsProgress() throws Exception {
        Path source = data("pause.bin", FileManifest.CHUNK_SIZE * 4);
        Events events = new Events(); FileReceiver receiver = server("pause", events);
        AtomicReference<FileSender> ref = new AtomicReference<>(); CountDownLatch paused = new CountDownLatch(1);
        Sent sent = new Sent() { public void onStart(String n, long size, long offset) { super.onStart(n, size, offset); ref.get().pause(); paused.countDown(); } };
        FileSender sender = new FileSender("127.0.0.1", receiver.getPort(), source.toFile(), "test", sent); ref.set(sender);
        Thread thread = new Thread(sender); thread.start(); resources.add(sender::stop);
        assertTrue(paused.await(3, TimeUnit.SECONDS)); Thread.sleep(250);
        assertTrue(sender.isPaused()); assertEquals(0, sender.getBytesSent());
        sender.resume(); thread.join(8000); assertFalse(thread.isAlive()); assertTrue(sent.complete, sent.error);
        events.await(); assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }
    @Test void receiverPauseBeyondReadTimeoutKeepsConnectionAlive() throws Exception {
        Path source = data("long-pause.bin", FileManifest.CHUNK_SIZE * 2);
        AtomicReference<FileReceiver> ref = new AtomicReference<>(); CountDownLatch paused = new CountDownLatch(1);
        Events events = new Events() {
            public void onStart(String n, String p, long total, long offset) { ref.get().pause(); paused.countDown(); }
        };
        FileReceiver receiver = server("long-pause", events); ref.set(receiver);
        Sent sent = new Sent(); FileSender sender = new FileSender("127.0.0.1", receiver.getPort(), source.toFile(), "test", sent);
        resources.add(sender::stop); Thread thread = new Thread(sender); thread.start();
        assertTrue(paused.await(3, TimeUnit.SECONDS));
        assertFalse(events.finished.await(TransferProtocol.READ_TIMEOUT + 600L, TimeUnit.MILLISECONDS));
        assertTrue(thread.isAlive()); assertEquals(0, sent.retries.get()); assertEquals(0, sender.getBytesSent());
        receiver.resume(); thread.join(5000); events.await(); assertTrue(sent.complete, sent.error);
        assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }
    @Test void cancellingIncomingTransferKeepsServerAndNextTransferWorks() throws Exception {
        Path source = data("cancel.bin", 4 * FileManifest.CHUNK_SIZE);
        CountDownLatch started = new CountDownLatch(1); AtomicReference<FileReceiver> ref = new AtomicReference<>();
        Events events = new Events() { public void onStart(String n, String p, long total, long offset) { ref.get().pause(); started.countDown(); } };
        FileReceiver receiver = server("cancel", events); ref.set(receiver);
        Sent first = new Sent(); FileSender sender = new FileSender("127.0.0.1", receiver.getPort(), source.toFile(), "test", first);
        Thread thread = new Thread(sender); thread.start(); resources.add(sender::stop);
        assertTrue(started.await(3, TimeUnit.SECONDS)); receiver.cancelCurrentTransfer();
        events.await(); thread.join(5000); assertFalse(thread.isAlive()); assertEquals(1, events.stopped.get()); assertTrue(receiver.isRunning());
        assertFalse(first.complete); assertEquals(0, first.retries.get(), "Hủy ở máy nhận không được tự gửi lại");
        Events second = new Events(); receiver.setListener(second); send(receiver, source); second.await();
        assertEquals(1, second.complete.get()); assertEquals(-1, Files.mismatch(source, second.saved.toPath()));
    }
    @Test void folderAutomaticallyExtractsNestedEmptyAndHiddenFiles() throws Exception {
        Path folder = temp.resolve("folder"); Files.createDirectories(folder.resolve("nested/empty"));
        Files.writeString(folder.resolve("nested/note.txt"), "Dữ liệu thư mục"); Files.writeString(folder.resolve(".hidden"), "hidden");
        Files.writeString(temp.resolve("folder.zip"), "ZIP có sẵn phải giữ");
        SharedFileRegistry registry = new SharedFileRegistry(temp.resolve("cache")); resources.add(registry);
        var prepared = registry.prepare(folder.toFile());
        Events events = new Events(); FileReceiver receiver = server("folder-result", events);
        Sent sent = new Sent(); new FileSender("127.0.0.1", receiver.getPort(), prepared, "test", sent).run(); events.await();
        assertTrue(sent.complete, sent.error); assertTrue(events.saved.isDirectory());
        assertEquals("Dữ liệu thư mục", Files.readString(events.saved.toPath().resolve("nested/note.txt")));
        assertTrue(Files.isDirectory(events.saved.toPath().resolve("nested/empty")));
        assertEquals("hidden", Files.readString(events.saved.toPath().resolve(".hidden")));
        assertEquals("ZIP có sẵn phải giữ", Files.readString(temp.resolve("folder.zip")));
    }
    @Test void searchesRealFilesAndDownloadsFromTwoRealPeers() throws Exception {
        Path source = data("distributed.bin", 16 * FileManifest.CHUNK_SIZE + 13);
        List<SharedFile> results = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            SharedFileRegistry registry = new SharedFileRegistry(temp.resolve("catalog" + i)); resources.add(registry);
            registry.publish(List.of(registry.prepare(source.toFile())));
            FileReceiver peer = server("peer" + i, new Events()); peer.setRegistry(registry);
            results.addAll(PeerClient.search(new Peer("same-name", "127.0.0.1", peer.getPort()), "distributed"));
        }
        assertEquals(2, results.size());
        Events events = new Events(); MultiSourceDownloader downloader = new MultiSourceDownloader(results, temp.resolve("multi").toFile(), events);
        downloader.run(); events.await(); assertEquals(1, events.complete.get(), events.error);
        assertEquals(2, downloader.getUsedSources().size()); assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }
    @Test void parallelDownloadFallsBackFromCorruptedAndOfflineSources() throws Exception {
        Path source = data("fallback.bin", 12 * FileManifest.CHUNK_SIZE + 11); FileManifest manifest = FileManifest.create(source.toFile());
        AtomicInteger active = new AtomicInteger(), peak = new AtomicInteger();
        ChunkPeer good = new ChunkPeer(manifest, Files.readAllBytes(source), false, active, peak); resources.add(good);
        ChunkPeer corrupt = new ChunkPeer(manifest, Files.readAllBytes(source), true, active, peak); resources.add(corrupt);
        int offline; try (ServerSocket probe = new ServerSocket(0)) { offline = probe.getLocalPort(); }
        List<SharedFile> results = List.of(good.file(), corrupt.file(), new SharedFile(manifest, new Peer("offline", "127.0.0.1", offline)));
        Events events = new Events(); MultiSourceDownloader downloader = new MultiSourceDownloader(results, temp.resolve("fallback").toFile(), events);
        downloader.run(); events.await(); assertEquals(1, events.complete.get(), events.error);
        assertTrue(peak.get() >= 2, "Phải có các kết nối mảnh đồng thời");
        assertTrue(corrupt.requests.get() > 0); assertEquals(Set.of(good.file().peer().key()), downloader.getUsedSources());
        assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }
    @Test void multiSourceResumesSparseVerifiedChunks() throws Exception {
        Path source = data("sparse.bin", 7 * FileManifest.CHUNK_SIZE + 23); FileManifest manifest = FileManifest.create(source.toFile());
        File destination = temp.resolve("sparse").toFile(); PartialFile partial = new PartialFile(manifest, destination);
        byte[] all = Files.readAllBytes(source);
        for (int index : new int[]{1, 4}) partial.writeChunk(index, Arrays.copyOfRange(all, index * manifest.chunkSize(), (index + 1) * manifest.chunkSize()), manifest.chunkHashes().get(index));
        ChunkPeer peer = new ChunkPeer(manifest, all, false, new AtomicInteger(), new AtomicInteger()); resources.add(peer);
        Events events = new Events(); new MultiSourceDownloader(List.of(peer.file()), destination, events).run(); events.await();
        assertEquals(2L * manifest.chunkSize(), events.offset); assertEquals(manifest.chunkCount() - 2, peer.requests.get());
        assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }
    @Test void multiSourceCanPauseCancelAndResumeWithoutLosingVerifiedChunks() throws Exception {
        Path source = data("cancel-multi.bin", 40 * FileManifest.CHUNK_SIZE + 23); FileManifest manifest = FileManifest.create(source.toFile());
        ChunkPeer peer = new ChunkPeer(manifest, Files.readAllBytes(source), false, new AtomicInteger(), new AtomicInteger()); resources.add(peer);
        File destination = temp.resolve("cancel-multi").toFile();
        AtomicReference<MultiSourceDownloader> ref = new AtomicReference<>(); CountDownLatch started = new CountDownLatch(1), progressed = new CountDownLatch(1);
        Events first = new Events() {
            public void onStart(String n, String p, long total, long offset) { super.onStart(n, p, total, offset); ref.get().pause(); started.countDown(); }
            public void onProgress(String n, long bytes, long total, int percent, double speed) { ref.get().pause(); progressed.countDown(); }
        };
        MultiSourceDownloader transfer = new MultiSourceDownloader(List.of(peer.file()), destination, first); ref.set(transfer);
        Thread thread = new Thread(transfer); thread.start(); resources.add(transfer::stop);
        assertTrue(started.await(2, TimeUnit.SECONDS)); Thread.sleep(200); assertEquals(0, peer.requests.get());
        transfer.resume(); assertTrue(progressed.await(4, TimeUnit.SECONDS)); transfer.stop(); thread.join(5000); first.await();
        assertFalse(thread.isAlive()); assertEquals(1, first.stopped.get()); assertEquals(0, first.complete.get());
        long saved = new PartialFile(manifest, destination).bytesReceived(); assertTrue(saved > 0 && saved < manifest.size());
        Events resumed = new Events(); new MultiSourceDownloader(List.of(peer.file()), destination, resumed).run(); resumed.await();
        assertEquals(saved, resumed.offset); assertEquals(1, resumed.complete.get(), resumed.error);
        assertEquals(-1, Files.mismatch(source, resumed.saved.toPath()));
    }
    @Test void sendsMessageToActualPeer() throws Exception {
        FileReceiver peer = server("message", new Events()); AtomicReference<String> message = new AtomicReference<>();
        peer.setMessageListener((name, text) -> message.set(name + ": " + text));
        PeerClient.sendMessage(new Peer("receiver", "127.0.0.1", peer.getPort()), "sender", "Xin chào");
        assertTrue(message.get().contains("Xin chào")); assertTrue(message.get().contains("sender"));
    }
    @Test void failedConnectionReportsErrorAndDoesNotComplete() throws Exception {
        int port; try (ServerSocket probe = new ServerSocket(0)) { port = probe.getLocalPort(); }
        Sent events = new Sent(); new FileSender("127.0.0.1", port, data("refused.bin", 1).toFile(), "test", events).run();
        assertFalse(events.complete); assertNotNull(events.error); assertEquals(4, events.retries.get());
    }

    static class ChunkPeer implements AutoCloseable {
        final FileManifest manifest; final byte[] data; final boolean corrupt;
        final ServerSocket server; final ExecutorService pool = Executors.newCachedThreadPool();
        final AtomicInteger requests = new AtomicInteger(), active, peak;
        ChunkPeer(FileManifest manifest, byte[] data, boolean corrupt, AtomicInteger active, AtomicInteger peak) throws IOException {
            this.manifest = manifest; this.data = data; this.corrupt = corrupt; this.active = active; this.peak = peak;
            server = new ServerSocket(0);
            pool.submit(() -> {
                while (!server.isClosed()) {
                    try { Socket socket = server.accept(); pool.submit(() -> serve(socket)); }
                    catch (IOException | RejectedExecutionException e) { break; }
                }
            });
        }
        SharedFile file() { return new SharedFile(manifest, new Peer(corrupt ? "corrupt" : "good", "127.0.0.1", server.getLocalPort())); }
        void serve(Socket socket) {
            int count = active.incrementAndGet(); peak.accumulateAndGet(count, Math::max); requests.incrementAndGet();
            try (socket) {
                socket.setSoTimeout(3000); DataInputStream in = new DataInputStream(socket.getInputStream()); DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                assertEquals(TransferProtocol.VERSION, in.readUTF()); assertEquals("CHUNK", in.readUTF()); assertEquals(manifest.id(), in.readUTF()); int index = in.readInt();
                Thread.sleep(50);
                byte[] bytes = Arrays.copyOfRange(data, index * manifest.chunkSize(), index * manifest.chunkSize() + manifest.chunkLength(index));
                if (corrupt) bytes[0] ^= 1;
                out.writeUTF("READY"); out.writeInt(index); out.writeInt(bytes.length); out.writeUTF(manifest.chunkHashes().get(index)); out.write(bytes); out.flush();
            } catch (Exception ignored) { } finally { active.decrementAndGet(); }
        }
        public void close() throws Exception { server.close(); pool.shutdownNow(); pool.awaitTermination(2, TimeUnit.SECONDS); }
    }
}
