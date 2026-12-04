package com.mycompany.p2pfilesharing.network.tcp;

import com.mycompany.p2pfilesharing.model.FileManifest;
import com.mycompany.p2pfilesharing.utils.ZipUtils;
import java.io.*;
import java.nio.file.*;
import java.util.*;

/** Chỉ công bố các file mà người dùng chủ động chọn chia sẻ. */
public final class SharedFileRegistry implements AutoCloseable {
    public record Prepared(File file, FileManifest manifest, boolean temporary) { }
    private volatile Map<String, Prepared> files = Map.of();
    private final Path cache;

    public SharedFileRegistry(Path cache) throws IOException {
        this.cache = cache;
        Files.createDirectories(cache);
    }
    public Prepared prepare(File source) throws IOException {
        if (!source.isDirectory()) return new Prepared(source, FileManifest.create(source), false);
        FileManifest.validateName(source.getName());
        Path zip = Files.createTempFile(cache, "folder-", ".zip");
        try {
            ZipUtils.zipFolder(source, zip.toFile());
            return new Prepared(zip.toFile(), FileManifest.create(zip.toFile(), source.getName() + ".zip", source.getName()), true);
        } catch (IOException | RuntimeException e) { Files.deleteIfExists(zip); throw e; }
    }
    public synchronized void publish(List<Prepared> prepared) {
        Map<String, Prepared> snapshot = new LinkedHashMap<>();
        for (Prepared entry : prepared) snapshot.put(entry.manifest().id(), entry);
        files = Map.copyOf(snapshot);
    }
    public List<FileManifest> search(String keyword) {
        String query = keyword.toLowerCase(Locale.ROOT);
        return files.values().stream().map(Prepared::manifest)
                .filter(m -> m.fileName().toLowerCase(Locale.ROOT).contains(query))
                .sorted(Comparator.comparing(FileManifest::fileName)).limit(500).toList();
    }
    public byte[] chunk(String id, int index) throws IOException {
        Prepared entry = files.get(id);
        if (entry == null) throw new IOException("File không còn được chia sẻ");
        int length;
        try { length = entry.manifest().chunkLength(index); }
        catch (IllegalArgumentException e) { throw new IOException(e.getMessage(), e); }
        if (entry.file().length() != entry.manifest().size()) throw new IOException("File nguồn đã thay đổi; hãy chia sẻ lại");
        byte[] bytes = new byte[length];
        try (RandomAccessFile raf = new RandomAccessFile(entry.file(), "r")) {
            raf.seek((long) index * entry.manifest().chunkSize()); raf.readFully(bytes);
        }
        return bytes;
    }
    public FileManifest manifest(String id) throws IOException {
        Prepared entry = files.get(id);
        if (entry == null) throw new IOException("Không tìm thấy file chia sẻ");
        return entry.manifest();
    }
    public static void dispose(Prepared prepared) {
        if (prepared != null && prepared.temporary()) {
            try { Files.deleteIfExists(prepared.file().toPath()); } catch (IOException ignored) { }
        }
    }
    @Override public void close() throws IOException { files = Map.of(); PartialFile.deleteOwnedTree(cache); }
}
