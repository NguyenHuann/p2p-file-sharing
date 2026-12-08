package com.mycompany.p2pfilesharing;

import com.mycompany.p2pfilesharing.model.FileManifest;
import com.mycompany.p2pfilesharing.model.Peer;
import com.mycompany.p2pfilesharing.model.SharedFile;
import com.mycompany.p2pfilesharing.network.tcp.FileReceiver;
import com.mycompany.p2pfilesharing.network.tcp.FileSender;
import com.mycompany.p2pfilesharing.network.tcp.MultiSourceDownloader;
import com.mycompany.p2pfilesharing.network.tcp.PeerClient;
import com.mycompany.p2pfilesharing.network.tcp.SharedFileRegistry;
import com.mycompany.p2pfilesharing.utils.HashUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.*;

@Timeout(30)
class TransferIntegrationTest {

    @TempDir
    Path temp;

    final List<AutoCloseable> resources = new ArrayList<>();

    @AfterEach
    void close() throws Exception {
        for (AutoCloseable resource : resources.reversed()) {
            resource.close();
        }
    }

    Path data(String name, int size) throws IOException {
        Path file = temp.resolve(name);
        Files.createDirectories(file.getParent());
        byte[] bytes = new byte[size];
        new Random(42).nextBytes(bytes);
        Files.write(file, bytes);
        return file;
    }

    static void until(BooleanSupplier condition) throws Exception {
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(8);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > end) {
                fail("Điều kiện không đạt trong thời gian chờ");
            }
            Thread.sleep(10);
        }
    }

    static class Events implements FileReceiver.FileReceiverListener {
        final AtomicInteger complete = new AtomicInteger();
        final AtomicInteger errors = new AtomicInteger();
        final AtomicInteger stopped = new AtomicInteger();
        final CountDownLatch finished = new CountDownLatch(1);
        volatile File saved;
        volatile long offset;
        volatile String error;

        @Override
        public void onStart(String fileName, String senderIp, long totalBytes, long startOffset) {
            this.offset = startOffset;
        }

        @Override
        public void onCompleted(String fileName, File savedFile, long totalBytes) {
            this.saved = savedFile;
            complete.incrementAndGet();
        }

        @Override
        public void onError(String fileName, String errorMessage, Exception ex) {
            this.error = errorMessage;
            errors.incrementAndGet();
        }

        @Override
        public void onStopped(String fileName, long bytesReceived) {
            stopped.incrementAndGet();
        }

        @Override
        public void onFinished() {
            finished.countDown();
        }

        void await() throws InterruptedException {
            assertTrue(finished.await(8, TimeUnit.SECONDS));
        }
    }

    static class Sent implements FileSender.FileSenderListener {
        volatile long offset;
        volatile String error;
        volatile boolean complete;
        final AtomicInteger retries = new AtomicInteger();

        @Override
        public void onStart(String fileName, long totalBytes, long startOffset) {
            this.offset = startOffset;
        }

        @Override
        public void onCompleted(String fileName, long totalBytes) {
            complete = true;
        }

        @Override
        public void onError(String fileName, String errorMessage, Exception ex) {
            this.error = errorMessage;
        }

        @Override
        public void onRetrying(String fileName, int attempt, String reason) {
            retries.incrementAndGet();
        }
    }

    FileReceiver server(String folder, Events events) throws IOException {
        FileReceiver receiver = new FileReceiver(0, temp.resolve(folder).toFile(), events);
        receiver.start();
        resources.add(receiver::stop);
        return receiver;
    }

    Sent send(FileReceiver receiver, Path source) throws Exception {
        until(() -> !receiver.isReceiving());
        Sent sent = new Sent();
        new FileSender("127.0.0.1", receiver.getPort(), source.toFile(), "test", sent).run();
        assertTrue(sent.complete, sent.error);
        assertNull(sent.error);
        return sent;
    }

    static class RawPush implements AutoCloseable {
        final Socket socket;
        final DataInputStream in;
        final DataOutputStream out;
        final long offset;

        RawPush(int port, String fileName, long size, String sha1, String folderName) throws IOException {
            socket = FileReceiver.connect("127.0.0.1", port);
            in = new DataInputStream(socket.getInputStream());
            out = new DataOutputStream(socket.getOutputStream());
            FileReceiver.sendCommand(out, "PUSH");
            out.writeUTF("raw-test");
            out.writeUTF(fileName);
            out.writeLong(size);
            out.writeUTF(sha1);
            out.writeUTF(folderName);
            out.flush();
            assertEquals("READY", in.readUTF());
            offset = in.readLong();
        }

        void chunk(int index, byte[] bytes, String hash) throws IOException {
            out.writeInt(index);
            out.writeInt(bytes.length);
            out.writeUTF(hash);
            out.write(bytes);
            out.flush();
        }

        String reply() throws IOException {
            String value;
            do {
                value = in.readUTF();
            } while ("PAUSED".equals(value));
            return value;
        }

        @Override
        public void close() throws IOException {
            socket.close();
        }
    }

    @Test
    void transfersBinaryAndEmptyFile() throws Exception {
        for (int size : new int[]{0, 1_048_699}) {
            Events events = new Events();
            FileReceiver receiver = server("received-" + size, events);
            Path source = data("source-" + size + ".bin", size);
            send(receiver, source);
            events.await();
            assertEquals(1, events.complete.get());
            assertEquals(0, events.errors.get());
            assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
        }
    }

    @Test
    void rejectsCorruptChunkWithoutReportingCompletion() throws Exception {
        Path source = data("chunk.bin", 100);
        String sha1 = HashUtils.calculateFileSHA1(source.toFile());
        Events events = new Events();
        FileReceiver receiver = server("corrupt-chunk", events);
        try (RawPush push = new RawPush(receiver.getPort(), "chunk.bin", 100, sha1, "")) {
            byte[] bytes = Files.readAllBytes(source);
            String expectedChunkHash = HashUtils.calculateSHA1(bytes);
            bytes[0] ^= 1;
            push.chunk(0, bytes, expectedChunkHash);
            assertTrue(push.reply().startsWith("ERROR"));
        }
        events.await();
        assertEquals(0, events.complete.get());
        assertEquals(1, events.errors.get());
        assertFalse(Files.exists(temp.resolve("corrupt-chunk/chunk.bin")));
    }

    @Test
    void rejectsWholeFileHashMismatch() throws Exception {
        Path source = data("whole.bin", 100);
        Events events = new Events();
        FileReceiver receiver = server("bad-whole", events);
        try (RawPush push = new RawPush(receiver.getPort(), "whole.bin", 100, "0".repeat(40), "")) {
            byte[] bytes = Files.readAllBytes(source);
            push.chunk(0, bytes, HashUtils.calculateSHA1(bytes));
            assertEquals("OK", push.reply());
            push.out.writeInt(-1);
            push.out.flush();
            assertTrue(push.reply().startsWith("ERROR"));
        }
        events.await();
        assertEquals(0, events.complete.get());
        assertEquals(1, events.errors.get());
        assertFalse(Files.exists(temp.resolve("bad-whole/whole.bin")));
    }

    @Test
    void rejectsInvalidMetadataInPushHeader() throws Exception {
        Events events = new Events();
        FileReceiver receiver = server("empty-hash", events);
        try (Socket socket = FileReceiver.connect("127.0.0.1", receiver.getPort())) {
            DataOutputStream out = new DataOutputStream(socket.getOutputStream());
            DataInputStream in = new DataInputStream(socket.getInputStream());
            FileReceiver.sendCommand(out, "PUSH");
            out.writeUTF("raw");
            out.writeUTF("empty.bin");
            out.writeLong(0);
            out.writeUTF("");
            out.writeUTF("");
            out.flush();
            assertTrue(in.readUTF().startsWith("ERROR"));
        }
        assertEquals(0, events.complete.get());
        assertFalse(Files.exists(temp.resolve("empty-hash/empty.bin")));
    }

    @Test
    void resumesFromSavedOffsetAfterDisconnectAndServerRestart() throws Exception {
        Path source = data("resume.bin", 5 * FileReceiver.CHUNK_SIZE + 7);
        String sha1 = HashUtils.calculateFileSHA1(source.toFile());
        Events first = new Events();
        FileReceiver receiver = server("resume", first);

        try (RawPush push = new RawPush(receiver.getPort(), "resume.bin", Files.size(source), sha1, "");
             InputStream input = Files.newInputStream(source)) {
            for (int i = 0; i < 2; i++) {
                byte[] chunk = input.readNBytes(FileReceiver.CHUNK_SIZE);
                push.chunk(i, chunk, HashUtils.calculateSHA1(chunk));
                assertEquals("OK", push.reply());
            }
        }
        first.await();
        receiver.stop();

        Events next = new Events();
        FileReceiver restarted = server("resume", next);
        Sent sent = send(restarted, source);
        next.await();
        assertEquals(2L * FileReceiver.CHUNK_SIZE, sent.offset);
        assertEquals(-1, Files.mismatch(source, next.saved.toPath()));
    }

    @Test
    void senderReconnectsAutomaticallyAfterConnectionReset() throws Exception {
        Path source = data("automatic.bin", 4 * FileReceiver.CHUNK_SIZE + 19);
        Events events = new Events();
        FileReceiver receiver = server("automatic", events);

        ServerSocket proxy = new ServerSocket(0);
        resources.add(proxy::close);
        ExecutorService forwarding = Executors.newCachedThreadPool();
        resources.add(() -> {
            forwarding.shutdownNow();
            forwarding.awaitTermination(2, TimeUnit.SECONDS);
        });
        AtomicInteger connections = new AtomicInteger();

        Future<?> bridge = forwarding.submit(() -> {
            try {
                try (Socket first = proxy.accept()) {
                    connections.incrementAndGet();
                    DataInputStream in = new DataInputStream(first.getInputStream());
                    DataOutputStream out = new DataOutputStream(first.getOutputStream());
                    assertEquals(FileReceiver.PROTOCOL_VERSION, in.readUTF());
                    assertEquals("PUSH", in.readUTF());
                    in.readUTF();
                    in.readUTF();
                    in.readLong();
                    in.readUTF();
                    in.readUTF();
                    out.writeUTF("READY");
                    out.writeLong(0);
                    out.flush();
                    assertEquals(0, in.readInt());
                    int length = in.readInt();
                    in.readUTF();
                    in.readNBytes(length);
                    first.setSoLinger(true, 0);
                }
                try (Socket client = proxy.accept();
                     Socket backend = FileReceiver.connect("127.0.0.1", receiver.getPort())) {
                    connections.incrementAndGet();
                    Future<?> upload = forwarding.submit(() -> {
                        try {
                            client.getInputStream().transferTo(backend.getOutputStream());
                            backend.shutdownOutput();
                        } catch (IOException ignored) {
                        }
                    });
                    backend.getInputStream().transferTo(client.getOutputStream());
                    client.shutdownOutput();
                    upload.get(3, TimeUnit.SECONDS);
                }
            } catch (Exception e) {
                throw new RuntimeException(e);
            }
        });

        Sent sent = new Sent();
        new FileSender("127.0.0.1", proxy.getLocalPort(), source.toFile(), "test", sent).run();
        bridge.get(5, TimeUnit.SECONDS);
        events.await();
        assertTrue(sent.complete, sent.error);
        assertEquals(1, sent.retries.get());
        assertEquals(2, connections.get());
        assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }

    @Test
    void finishingAlreadyCompletedOffsetDoesNotResendChunks() throws Exception {
        Path source = data("last-chunk.bin", FileReceiver.CHUNK_SIZE + 7);
        String sha1 = HashUtils.calculateFileSHA1(source.toFile());
        Events first = new Events();
        FileReceiver receiver = server("already-verified", first);

        try (RawPush push = new RawPush(receiver.getPort(), "last-chunk.bin", Files.size(source), sha1, "");
             InputStream input = Files.newInputStream(source)) {
            byte[] c0 = input.readNBytes(FileReceiver.CHUNK_SIZE);
            push.chunk(0, c0, HashUtils.calculateSHA1(c0));
            assertEquals("OK", push.reply());
            byte[] c1 = input.readNBytes(7);
            push.chunk(1, c1, HashUtils.calculateSHA1(c1));
            assertEquals("OK", push.reply());
        }
        first.await();

        Events second = new Events();
        receiver.setListener(second);
        Sent sent = send(receiver, source);
        second.await();
        assertEquals(Files.size(source), sent.offset);
        assertEquals(-1, Files.mismatch(source, second.saved.toPath()));
    }

    @Test
    void keepsExistingFileWithDifferentContentByRenaming() throws Exception {
        Path source = data("same.bin", 2 * FileReceiver.CHUNK_SIZE + 19);
        Path dir = temp.resolve("same-name");
        Files.createDirectories(dir);
        Files.writeString(dir.resolve("same.bin"), "file cũ cần giữ");

        Events events = new Events();
        FileReceiver receiver = server("same-name", events);
        send(receiver, source);
        events.await();

        assertEquals("file cũ cần giữ", Files.readString(dir.resolve("same.bin")));
        assertEquals("same (1).bin", events.saved.getName());
        assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }

    @Test
    void senderPauseResumeKeepsProgress() throws Exception {
        Path source = data("pause.bin", FileReceiver.CHUNK_SIZE * 4);
        Events events = new Events();
        FileReceiver receiver = server("pause", events);
        AtomicReference<FileSender> ref = new AtomicReference<>();
        CountDownLatch paused = new CountDownLatch(1);

        Sent sent = new Sent() {
            @Override
            public void onStart(String n, long size, long offset) {
                super.onStart(n, size, offset);
                ref.get().pause();
                paused.countDown();
            }
        };
        FileSender sender = new FileSender("127.0.0.1", receiver.getPort(), source.toFile(), "test", sent);
        ref.set(sender);
        Thread thread = new Thread(sender);
        thread.start();
        resources.add(sender::stop);

        assertTrue(paused.await(3, TimeUnit.SECONDS));
        Thread.sleep(250);
        assertTrue(sender.isPaused());
        assertEquals(0, sender.getBytesSent());

        sender.resume();
        thread.join(8000);
        assertFalse(thread.isAlive());
        assertTrue(sent.complete, sent.error);
        events.await();
        assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }

    @Test
    void receiverPauseResumeKeepsConnectionAlive() throws Exception {
        Path source = data("receiver-pause.bin", FileReceiver.CHUNK_SIZE * 2);
        AtomicReference<FileReceiver> ref = new AtomicReference<>();
        CountDownLatch paused = new CountDownLatch(1);
        Events events = new Events() {
            @Override
            public void onStart(String n, String p, long total, long offset) {
                ref.get().pause();
                paused.countDown();
            }
        };
        FileReceiver receiver = server("receiver-pause", events);
        ref.set(receiver);

        Sent sent = new Sent();
        FileSender sender = new FileSender("127.0.0.1", receiver.getPort(), source.toFile(), "test", sent);
        resources.add(sender::stop);
        Thread thread = new Thread(sender);
        thread.start();

        assertTrue(paused.await(3, TimeUnit.SECONDS));
        Thread.sleep(1_200);
        assertTrue(thread.isAlive());
        assertEquals(0, sent.retries.get());

        receiver.resume();
        thread.join(5000);
        events.await();
        assertTrue(sent.complete, sent.error);
        assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }

    @Test
    void cancellingIncomingTransferKeepsServerAndNextTransferWorks() throws Exception {
        Path source = data("cancel.bin", 4 * FileReceiver.CHUNK_SIZE);
        CountDownLatch started = new CountDownLatch(1);
        AtomicReference<FileReceiver> ref = new AtomicReference<>();
        Events events = new Events() {
            @Override
            public void onStart(String n, String p, long total, long offset) {
                ref.get().pause();
                started.countDown();
            }
        };
        FileReceiver receiver = server("cancel", events);
        ref.set(receiver);

        Sent first = new Sent();
        FileSender sender = new FileSender("127.0.0.1", receiver.getPort(), source.toFile(), "test", first);
        Thread thread = new Thread(sender);
        thread.start();
        resources.add(sender::stop);

        assertTrue(started.await(3, TimeUnit.SECONDS));
        receiver.cancelCurrentTransfer();
        events.await();
        thread.join(5000);

        assertFalse(thread.isAlive());
        assertEquals(1, events.stopped.get());
        assertTrue(receiver.isRunning());
        assertFalse(first.complete);
        assertEquals(0, first.retries.get(), "Hủy ở máy nhận không được tự gửi lại");

        Events second = new Events();
        receiver.setListener(second);
        send(receiver, source);
        second.await();
        assertEquals(1, second.complete.get());
        assertEquals(-1, Files.mismatch(source, second.saved.toPath()));
    }

    @Test
    void folderAutomaticallyExtractsNestedEmptyAndHiddenFiles() throws Exception {
        Path folder = temp.resolve("folder");
        Files.createDirectories(folder.resolve("nested/empty"));
        Files.writeString(folder.resolve("nested/note.txt"), "Dữ liệu thư mục");
        Files.writeString(folder.resolve(".hidden"), "hidden");
        Files.writeString(temp.resolve("folder.zip"), "ZIP có sẵn phải giữ");

        SharedFileRegistry registry = new SharedFileRegistry(temp.resolve("cache"));
        resources.add(registry);
        var prepared = registry.prepare(folder.toFile());

        Events events = new Events();
        FileReceiver receiver = server("folder-result", events);
        Sent sent = new Sent();
        new FileSender("127.0.0.1", receiver.getPort(), prepared, "test", sent).run();
        events.await();

        assertTrue(sent.complete, sent.error);
        assertTrue(events.saved.isDirectory());
        assertEquals("Dữ liệu thư mục", Files.readString(events.saved.toPath().resolve("nested/note.txt")));
        assertTrue(Files.isDirectory(events.saved.toPath().resolve("nested/empty")));
        assertEquals("hidden", Files.readString(events.saved.toPath().resolve(".hidden")));
        assertEquals("ZIP có sẵn phải giữ", Files.readString(temp.resolve("folder.zip")));
    }

    @Test
    void searchesRealFilesAndDownloadsFromTwoRealPeers() throws Exception {
        Path source = data("distributed.bin", 16 * FileReceiver.CHUNK_SIZE + 13);
        List<SharedFile> results = new ArrayList<>();
        for (int i = 0; i < 2; i++) {
            SharedFileRegistry registry = new SharedFileRegistry(temp.resolve("catalog" + i));
            resources.add(registry);
            registry.publish(List.of(registry.prepare(source.toFile())));
            FileReceiver peer = server("peer" + i, new Events());
            peer.setRegistry(registry);
            results.addAll(PeerClient.search(new Peer("same-name", "127.0.0.1", peer.getPort()), "distributed"));
        }
        assertEquals(2, results.size());

        Events events = new Events();
        MultiSourceDownloader downloader = new MultiSourceDownloader(results, temp.resolve("multi").toFile(), events);
        downloader.run();
        events.await();

        assertEquals(1, events.complete.get(), events.error);
        assertEquals(2, downloader.getUsedSources().size());
        assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }

    @Test
    void parallelDownloadFallsBackFromCorruptedAndOfflineSources() throws Exception {
        Path source = data("fallback.bin", 12 * FileReceiver.CHUNK_SIZE + 11);
        FileManifest manifest = FileManifest.create(source.toFile());
        AtomicInteger active = new AtomicInteger();
        AtomicInteger peak = new AtomicInteger();

        ChunkPeer good = new ChunkPeer(manifest, Files.readAllBytes(source), false, active, peak);
        resources.add(good);
        ChunkPeer corrupt = new ChunkPeer(manifest, Files.readAllBytes(source), true, active, peak);
        resources.add(corrupt);

        int offline;
        try (ServerSocket probe = new ServerSocket(0)) {
            offline = probe.getLocalPort();
        }
        List<SharedFile> results = List.of(
                good.file(),
                corrupt.file(),
                new SharedFile(manifest, new Peer("offline", "127.0.0.1", offline))
        );

        Events events = new Events();
        MultiSourceDownloader downloader = new MultiSourceDownloader(results, temp.resolve("fallback").toFile(), events);
        downloader.run();
        events.await();

        assertEquals(1, events.complete.get(), events.error);
        assertTrue(peak.get() >= 2, "Phải có các kết nối mảnh đồng thời");
        assertTrue(corrupt.requests.get() > 0);
        assertEquals(Set.of(good.file().peer().key()), downloader.getUsedSources());
        assertEquals(-1, Files.mismatch(source, events.saved.toPath()));
    }

    @Test
    void multiSourceCanPauseStopAndCompleteOnRetry() throws Exception {
        Path source = data("cancel-multi.bin", 30 * FileReceiver.CHUNK_SIZE + 23);
        FileManifest manifest = FileManifest.create(source.toFile());
        ChunkPeer peer = new ChunkPeer(manifest, Files.readAllBytes(source), false, new AtomicInteger(), new AtomicInteger());
        resources.add(peer);

        File destination = temp.resolve("cancel-multi").toFile();
        AtomicReference<MultiSourceDownloader> ref = new AtomicReference<>();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch progressed = new CountDownLatch(1);
        Events first = new Events() {
            @Override
            public void onStart(String n, String p, long total, long offset) {
                super.onStart(n, p, total, offset);
                ref.get().pause();
                started.countDown();
            }

            @Override
            public void onProgress(String n, long bytes, long total, int percent, double speed) {
                ref.get().pause();
                progressed.countDown();
            }
        };

        MultiSourceDownloader transfer = new MultiSourceDownloader(List.of(peer.file()), destination, first);
        ref.set(transfer);
        Thread thread = new Thread(transfer);
        thread.start();
        resources.add(transfer::stop);

        assertTrue(started.await(2, TimeUnit.SECONDS));
        Thread.sleep(200);
        assertEquals(0, peer.requests.get());

        transfer.resume();
        assertTrue(progressed.await(4, TimeUnit.SECONDS));
        transfer.stop();
        thread.join(5000);
        first.await();
        assertFalse(thread.isAlive());
        assertEquals(1, first.stopped.get());
        assertEquals(0, first.complete.get());

        Events retried = new Events();
        new MultiSourceDownloader(List.of(peer.file()), destination, retried).run();
        retried.await();
        assertEquals(1, retried.complete.get(), retried.error);
        assertEquals(-1, Files.mismatch(source, retried.saved.toPath()));
    }

    @Test
    void sendsMessageToActualPeer() throws Exception {
        FileReceiver peer = server("message", new Events());
        AtomicReference<String> message = new AtomicReference<>();
        peer.setMessageListener((name, text) -> message.set(name + ": " + text));
        PeerClient.sendMessage(new Peer("receiver", "127.0.0.1", peer.getPort()), "sender", "Xin chào");
        assertTrue(message.get().contains("Xin chào"));
        assertTrue(message.get().contains("sender"));
    }

    @Test
    void failedConnectionReportsErrorAndDoesNotComplete() throws Exception {
        int port;
        try (ServerSocket probe = new ServerSocket(0)) {
            port = probe.getLocalPort();
        }
        Sent events = new Sent();
        new FileSender("127.0.0.1", port, data("refused.bin", 1).toFile(), "test", events).run();
        assertFalse(events.complete);
        assertNotNull(events.error);
        assertEquals(3, events.retries.get());
    }

    static class ChunkPeer implements AutoCloseable {
        final FileManifest manifest;
        final byte[] data;
        final boolean corrupt;
        final ServerSocket server;
        final ExecutorService pool = Executors.newCachedThreadPool();
        final AtomicInteger requests = new AtomicInteger();
        final AtomicInteger active;
        final AtomicInteger peak;

        ChunkPeer(FileManifest manifest, byte[] data, boolean corrupt, AtomicInteger active, AtomicInteger peak) throws IOException {
            this.manifest = manifest;
            this.data = data;
            this.corrupt = corrupt;
            this.active = active;
            this.peak = peak;
            this.server = new ServerSocket(0);
            pool.submit(() -> {
                while (!server.isClosed()) {
                    try {
                        Socket socket = server.accept();
                        pool.submit(() -> serve(socket));
                    } catch (IOException | RejectedExecutionException e) {
                        break;
                    }
                }
            });
        }

        SharedFile file() {
            return new SharedFile(manifest, new Peer(corrupt ? "corrupt" : "good", "127.0.0.1", server.getLocalPort()));
        }

        void serve(Socket socket) {
            int count = active.incrementAndGet();
            peak.accumulateAndGet(count, Math::max);
            requests.incrementAndGet();
            try (socket) {
                socket.setSoTimeout(3000);
                DataInputStream in = new DataInputStream(socket.getInputStream());
                DataOutputStream out = new DataOutputStream(socket.getOutputStream());
                assertEquals(FileReceiver.PROTOCOL_VERSION, in.readUTF());
                assertEquals("CHUNK", in.readUTF());
                assertEquals(manifest.id(), in.readUTF());
                int index = in.readInt();
                Thread.sleep(50);
                byte[] bytes = Arrays.copyOfRange(
                        data,
                        index * manifest.chunkSize(),
                        index * manifest.chunkSize() + manifest.chunkLength(index)
                );
                if (corrupt) {
                    bytes[0] ^= 1;
                }
                out.writeUTF("READY");
                out.writeInt(index);
                out.writeInt(bytes.length);
                out.writeUTF(manifest.chunkHashes().get(index));
                out.write(bytes);
                out.flush();
            } catch (Exception ignored) {
            } finally {
                active.decrementAndGet();
            }
        }

        @Override
        public void close() throws Exception {
            server.close();
            pool.shutdownNow();
            pool.awaitTermination(2, TimeUnit.SECONDS);
        }
    }
}
