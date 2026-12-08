package com.mycompany.p2pfilesharing.network.tcp;

import com.mycompany.p2pfilesharing.model.FileManifest;
import com.mycompany.p2pfilesharing.utils.ZipUtils;
import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

/**
 * Lưu danh sách các file và thư mục người dùng đang chia sẻ trên máy.
 * Thư mục được nén tạm bằng ZipUtils trước khi gửi hoặc công bố để tìm kiếm.
 */
public final class SharedFileRegistry implements AutoCloseable {

    public record Prepared(File file, FileManifest manifest, boolean temporary) { }

    private volatile Map<String, Prepared> sharedFiles = Map.of();
    private final Path cacheDir;

    public SharedFileRegistry(Path cacheDir) throws IOException {
        this.cacheDir = cacheDir;
        Files.createDirectories(cacheDir);
    }

    /** Chuẩn bị file hoặc nén thư mục thành .zip tạm và tạo metadata kiểm tra toàn vẹn. */
    public Prepared prepare(File source) throws IOException {
        if (!source.isDirectory()) {
            return new Prepared(source, FileManifest.create(source), false);
        }
        FileManifest.validateName(source.getName());
        Path zipPath = Files.createTempFile(cacheDir, "folder-", ".zip");
        try {
            ZipUtils.zipFolder(source, zipPath.toFile());
            FileManifest manifest = FileManifest.create(zipPath.toFile(), source.getName() + ".zip", source.getName());
            return new Prepared(zipPath.toFile(), manifest, true);
        } catch (IOException | RuntimeException e) {
            Files.deleteIfExists(zipPath);
            throw e;
        }
    }

    /** Công bố danh sách các file đang chia sẻ để các peer khác tìm kiếm. */
    public synchronized void publish(List<Prepared> preparedList) {
        Map<String, Prepared> snapshot = new LinkedHashMap<>();
        for (Prepared entry : preparedList) {
            snapshot.put(entry.manifest().id(), entry);
        }
        sharedFiles = Map.copyOf(snapshot);
    }

    /** Tìm file chia sẻ khớp từ khóa (tối đa 500 kết quả). */
    public List<FileManifest> search(String keyword) {
        String query = keyword.toLowerCase(Locale.ROOT);
        return sharedFiles.values().stream()
                .map(Prepared::manifest)
                .filter(m -> m.fileName().toLowerCase(Locale.ROOT).contains(query))
                .sorted(Comparator.comparing(FileManifest::fileName))
                .limit(500)
                .toList();
    }

    /** Đọc đúng một mảnh 64 KB theo chỉ số bằng RandomAccessFile để phục vụ lệnh CHUNK. */
    public byte[] chunk(String id, int index) throws IOException {
        Prepared entry = sharedFiles.get(id);
        if (entry == null) {
            throw new IOException("File không còn được chia sẻ");
        }
        int length;
        try {
            length = entry.manifest().chunkLength(index);
        } catch (IllegalArgumentException e) {
            throw new IOException(e.getMessage(), e);
        }
        if (entry.file().length() != entry.manifest().size()) {
            throw new IOException("File nguồn đã thay đổi; hãy chia sẻ lại");
        }

        byte[] bytes = new byte[length];
        try (RandomAccessFile raf = new RandomAccessFile(entry.file(), "r")) {
            raf.seek((long) index * entry.manifest().chunkSize());
            raf.readFully(bytes);
        }
        return bytes;
    }

    public FileManifest manifest(String id) throws IOException {
        Prepared entry = sharedFiles.get(id);
        if (entry == null) {
            throw new IOException("Không tìm thấy file chia sẻ");
        }
        return entry.manifest();
    }

    public static void dispose(Prepared prepared) {
        if (prepared != null && prepared.temporary()) {
            try {
                Files.deleteIfExists(prepared.file().toPath());
            } catch (IOException ignored) {
            }
        }
    }

    @Override
    public void close() throws IOException {
        sharedFiles = Map.of();
        FileReceiver.deleteTree(cacheDir);
    }
}
