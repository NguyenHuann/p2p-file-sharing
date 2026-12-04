package com.mycompany.p2pfilesharing.model;

import com.mycompany.p2pfilesharing.utils.HashUtils;
import java.io.*;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.List;

/** Metadata chung cho gửi trực tiếp và tải từng mảnh từ nhiều nguồn. */
public record FileManifest(String fileName, long size, String sha1, int chunkSize,
                           List<String> chunkHashes, String folderName) {
    public static final int CHUNK_SIZE = 64 * 1024;
    private static final int MAX_CHUNKS = 1_000_000;

    public FileManifest {
        validateName(fileName);
        folderName = folderName == null ? "" : folderName;
        if (!folderName.isEmpty()) validateName(folderName);
        if (size < 0 || chunkSize != CHUNK_SIZE || !validHash(sha1))
            throw new IllegalArgumentException("Metadata file không hợp lệ");
        chunkHashes = List.copyOf(chunkHashes);
        long count = size / chunkSize + (size % chunkSize == 0 ? 0 : 1);
        if (count > MAX_CHUNKS || chunkHashes.size() != count
                || chunkHashes.stream().anyMatch(hash -> !validHash(hash)))
            throw new IllegalArgumentException("Danh sách mã băm mảnh không hợp lệ");
    }

    public static void validateName(String name) {
        if (name == null || name.isBlank() || name.length() > 240 || name.equals(".") || name.equals("..")
                || name.matches(".*[\\\\/:*?\"<>|\\p{Cntrl}].*") || name.endsWith(".") || name.endsWith(" "))
            throw new IllegalArgumentException("Tên file/thư mục không hợp lệ");
    }

    public static boolean validHash(String hash) {
        return hash != null && hash.matches("[0-9a-f]{40}");
    }

    public String id() { return sha1 + "-" + size; }
    public boolean isFolder() { return !folderName.isEmpty(); }
    public int chunkCount() { return chunkHashes.size(); }
    public int chunkLength(int index) {
        if (index < 0 || index >= chunkCount()) throw new IllegalArgumentException("Mảnh ngoài phạm vi");
        return (int) Math.min(chunkSize, size - (long) index * chunkSize);
    }
    public boolean sameContent(FileManifest other) {
        return other != null && size == other.size && sha1.equals(other.sha1)
                && chunkSize == other.chunkSize && chunkHashes.equals(other.chunkHashes)
                && folderName.equals(other.folderName);
    }

    public static FileManifest create(File file) throws IOException {
        return create(file, file.getName(), "");
    }

    public static FileManifest create(File file, String name, String folder) throws IOException {
        if (!file.isFile()) throw new IOException("File không tồn tại: " + file);
        long length = file.length();
        List<String> hashes = new ArrayList<>();
        try (InputStream input = new BufferedInputStream(new FileInputStream(file))) {
            MessageDigest whole = MessageDigest.getInstance("SHA-1");
            byte[] buffer = new byte[CHUNK_SIZE];
            int count;
            long read = 0;
            while ((count = input.readNBytes(buffer, 0, buffer.length)) > 0) {
                if (Thread.currentThread().isInterrupted()) throw new InterruptedIOException("Đã hủy chuẩn bị file");
                hashes.add(HashUtils.calculateSHA1(buffer, 0, count));
                whole.update(buffer, 0, count);
                read += count;
            }
            if (read != length || file.length() != length) throw new IOException("File thay đổi trong lúc chuẩn bị");
            return new FileManifest(name, length, HashUtils.bytesToHex(whole.digest()), CHUNK_SIZE, hashes, folder);
        } catch (NoSuchAlgorithmException e) {
            throw new IOException(e);
        }
    }

    public void write(DataOutputStream out) throws IOException {
        out.writeUTF(fileName); out.writeLong(size); out.writeUTF(sha1);
        out.writeInt(chunkSize); out.writeUTF(folderName); out.writeInt(chunkCount());
        for (String hash : chunkHashes) out.writeUTF(hash);
    }

    public static FileManifest read(DataInputStream in) throws IOException {
        try {
            String name = in.readUTF(); long size = in.readLong(); String hash = in.readUTF();
            int chunkSize = in.readInt(); String folder = in.readUTF(); int count = in.readInt();
            long expected = size < 0 ? -1 : size / CHUNK_SIZE + (size % CHUNK_SIZE == 0 ? 0 : 1);
            if (count < 0 || count > MAX_CHUNKS || count != expected || chunkSize != CHUNK_SIZE)
                throw new IOException("Metadata kích thước không hợp lệ");
            List<String> hashes = new ArrayList<>(count);
            for (int i = 0; i < count; i++) hashes.add(in.readUTF());
            return new FileManifest(name, size, hash, chunkSize, hashes, folder);
        } catch (IllegalArgumentException e) { throw new IOException(e.getMessage(), e); }
    }
}
