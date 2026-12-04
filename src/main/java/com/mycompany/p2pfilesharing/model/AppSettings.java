package com.mycompany.p2pfilesharing.model;

import java.io.*;
import java.nio.file.*;
import java.util.Properties;

public record AppSettings(String peerName, int tcpPort, File saveDirectory) {
    public AppSettings {
        if (peerName == null || peerName.isBlank() || peerName.length() > 64 || peerName.matches(".*[|\\p{Cntrl}].*"))
            throw new IllegalArgumentException("Tên máy cần 1–64 ký tự, không chứa dấu | hoặc ký tự điều khiển");
        if (tcpPort < 1024 || tcpPort > 65535) throw new IllegalArgumentException("Cổng TCP cần từ 1024 đến 65535");
        if (saveDirectory == null || saveDirectory.getPath().isBlank()) throw new IllegalArgumentException("Chưa chọn thư mục lưu");
        saveDirectory = saveDirectory.getAbsoluteFile();
    }
    public void validateDirectory() throws IOException {
        Files.createDirectories(saveDirectory.toPath());
        Path probe = Files.createTempFile(saveDirectory.toPath(), ".p2p-write-", ".tmp"); Files.delete(probe);
    }
    public static AppSettings load(Path path) throws IOException {
        Properties props = new Properties();
        if (Files.exists(path)) try (InputStream in = Files.newInputStream(path)) { props.load(in); }
        try {
            return new AppSettings(props.getProperty("peerName", "PC-" + System.getProperty("user.name", "Peer")),
                    Integer.parseInt(props.getProperty("tcpPort", "9000")),
                    new File(props.getProperty("saveDirectory", new File(System.getProperty("user.home"), "P2PShare").getPath())));
        } catch (IllegalArgumentException e) { throw new IOException("Cấu hình đã lưu không hợp lệ: " + e.getMessage(), e); }
    }
    public void save(Path path) throws IOException {
        Files.createDirectories(path.toAbsolutePath().getParent());
        Properties props = new Properties(); props.setProperty("peerName", peerName);
        props.setProperty("tcpPort", String.valueOf(tcpPort)); props.setProperty("saveDirectory", saveDirectory.getPath());
        Path temp = Files.createTempFile(path.toAbsolutePath().getParent(), "settings-", ".tmp");
        try {
            try (OutputStream out = Files.newOutputStream(temp)) { props.store(out, "P2P File Sharing"); }
            try { Files.move(temp, path, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE); }
            catch (AtomicMoveNotSupportedException e) { Files.move(temp, path, StandardCopyOption.REPLACE_EXISTING); }
        } finally { Files.deleteIfExists(temp); }
    }
}
