package com.mycompany.p2pfilesharing.network.tcp;

import com.mycompany.p2pfilesharing.model.FileManifest;
import com.mycompany.p2pfilesharing.utils.HashUtils;
import com.mycompany.p2pfilesharing.utils.ZipUtils;
import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.function.BooleanSupplier;

/** Lưu các mảnh đã xác minh; file đích chỉ xuất hiện khi kiểm tra toàn vẹn xong. */
public final class PartialFile {
    private final FileManifest manifest;
    private final Path directory, part, state;
    private final BitSet verified = new BitSet();
    private long verifiedBytes;

    public PartialFile(FileManifest manifest, File destination) throws IOException {
        this.manifest = manifest;
        directory = destination.toPath().toAbsolutePath().normalize();
        Files.createDirectories(directory);
        Path work = directory.resolve(".p2p-partials");
        Files.createDirectories(work);
        String key = manifest.id() + "-" + HashUtils.calculateStringHash(manifest.fileName(), "SHA-1");
        part = work.resolve(key + ".part"); state = work.resolve(key + ".state");
        if (Files.isRegularFile(state) && Files.isRegularFile(part)) {
            try (DataInputStream in = new DataInputStream(Files.newInputStream(state))) {
                if ("P2P-STATE2".equals(in.readUTF()) && manifest.id().equals(in.readUTF())
                        && manifest.fileName().equals(in.readUTF()) && manifest.folderName().equals(in.readUTF())) {
                    int count = in.readInt();
                    if (count < 0 || count > (manifest.chunkCount() + 7) / 8) throw new IOException("Trạng thái lỗi");
                    byte[] bytes = in.readNBytes(count);
                    if (bytes.length != count) throw new EOFException();
                    verified.or(BitSet.valueOf(bytes));
                    if (verified.length() > manifest.chunkCount()) verified.clear();
                }
            } catch (IOException | RuntimeException ignored) { verified.clear(); }
        }
        try (RandomAccessFile raf = new RandomAccessFile(part.toFile(), "rw")) {
            if (raf.length() != manifest.size()) { raf.setLength(manifest.size()); verified.clear(); }
            // Không tin mù trạng thái trên đĩa: xác minh lại các mảnh trước khi resume.
            for (int i = verified.nextSetBit(0); i >= 0; i = verified.nextSetBit(i + 1)) {
                byte[] bytes = new byte[manifest.chunkLength(i)];
                raf.seek((long) i * manifest.chunkSize()); raf.readFully(bytes);
                if (!manifest.chunkHashes().get(i).equals(HashUtils.calculateSHA1(bytes))) verified.clear(i);
            }
        }
        for (int i = verified.nextSetBit(0); i >= 0; i = verified.nextSetBit(i + 1)) verifiedBytes += manifest.chunkLength(i);
        saveState();
    }

    public synchronized boolean hasChunk(int index) { return verified.get(index); }
    public synchronized List<Integer> missingChunks() {
        List<Integer> missing = new ArrayList<>();
        for (int i = 0; i < manifest.chunkCount(); i++) if (!verified.get(i)) missing.add(i);
        return missing;
    }
    public synchronized long bytesReceived() {
        return verifiedBytes;
    }
    public synchronized long contiguousOffset() {
        return Math.min(manifest.size(), (long) verified.nextClearBit(0) * manifest.chunkSize());
    }
    public synchronized void writeChunk(int index, byte[] bytes, String hash) throws IOException {
        if (index < 0 || index >= manifest.chunkCount() || bytes.length != manifest.chunkLength(index)
                || !manifest.chunkHashes().get(index).equals(hash) || !hash.equals(HashUtils.calculateSHA1(bytes)))
            throw new IOException("Mã băm mảnh dữ liệu không khớp");
        try (RandomAccessFile raf = new RandomAccessFile(part.toFile(), "rw")) {
            raf.seek((long) index * manifest.chunkSize()); raf.write(bytes); raf.getFD().sync();
        }
        if (!verified.get(index)) { verified.set(index); verifiedBytes += bytes.length; }
        saveState();
    }
    private void saveState() throws IOException {
        Path temp = Files.createTempFile(state.getParent(), "state-", ".tmp");
        try {
            try (DataOutputStream out = new DataOutputStream(Files.newOutputStream(temp))) {
                out.writeUTF("P2P-STATE2"); out.writeUTF(manifest.id());
                out.writeUTF(manifest.fileName()); out.writeUTF(manifest.folderName());
                byte[] bits = verified.toByteArray(); out.writeInt(bits.length); out.write(bits);
            }
            move(temp, state, true);
        } finally { Files.deleteIfExists(temp); }
    }

    public synchronized File finish() throws IOException {
        return finish(() -> false);
    }
    public synchronized File finish(BooleanSupplier cancelled) throws IOException {
        checkCancelled(cancelled);
        if (verified.cardinality() != manifest.chunkCount()) throw new IOException("Chưa nhận đủ các mảnh");
        if (!HashUtils.verifyFileIntegrity(part.toFile(), manifest.sha1(), "SHA-1"))
            throw new IOException("Mã băm toàn file không khớp");
        checkCancelled(cancelled);
        Path target;
        if (manifest.isFolder()) {
            Path staging = Files.createTempDirectory(part.getParent(), "extract-");
            try {
                ZipUtils.unzip(part.toFile(), staging.toFile());
                Path folder = staging.resolve(manifest.folderName());
                if (!Files.isDirectory(folder)) throw new IOException("ZIP không chứa thư mục đã khai báo");
                try (var entries = Files.list(staging)) {
                    if (entries.count() != 1) throw new IOException("ZIP có nội dung ngoài thư mục đã khai báo");
                }
                target = availableName(directory.resolve(manifest.folderName()));
                checkCancelled(cancelled);
                move(folder, target, false);
                Files.delete(part);
            } finally { deleteOwnedTree(staging); }
        } else {
            target = directory.resolve(manifest.fileName());
            if (Files.isRegularFile(target) && HashUtils.verifyFileIntegrity(target.toFile(), manifest.sha1(), "SHA-1")) {
                checkCancelled(cancelled);
                Files.delete(part);
            } else {
                target = availableName(target); move(part, target, false);
            }
        }
        Files.deleteIfExists(state);
        return target.toFile();
    }
    private static void checkCancelled(BooleanSupplier cancelled) throws InterruptedIOException {
        if (cancelled.getAsBoolean() || Thread.currentThread().isInterrupted()) throw new InterruptedIOException("Đã hủy truyền tải");
    }
    private static Path availableName(Path target) {
        if (!Files.exists(target)) return target;
        String name = target.getFileName().toString();
        int dot = name.lastIndexOf('.');
        String base = dot > 0 ? name.substring(0, dot) : name;
        String extension = dot > 0 ? name.substring(dot) : "";
        for (int n = 1; ; n++) {
            Path candidate = target.resolveSibling(base + " (" + n + ")" + extension);
            if (!Files.exists(candidate)) return candidate;
        }
    }
    private static void move(Path source, Path target, boolean replace) throws IOException {
        try {
            if (replace) Files.move(source, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
            else Files.move(source, target);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }
    static void deleteOwnedTree(Path path) throws IOException {
        if (!Files.exists(path)) return;
        try (var paths = Files.walk(path)) {
            for (Path entry : paths.sorted(Comparator.reverseOrder()).toList()) Files.deleteIfExists(entry);
        }
    }
}
