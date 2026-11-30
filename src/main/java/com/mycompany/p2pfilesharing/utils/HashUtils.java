package com.mycompany.p2pfilesharing.utils;

import java.io.File;
import java.io.FileInputStream;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

/**
 * Tiện ích băm dữ liệu (MD5 / SHA-1 / SHA-256) phục vụ kiểm tra tính toàn vẹn của file và từng mảnh dữ liệu (chunks).
 * Nhiệm vụ 4 - Xử lý tính toán và kiểm tra toàn vẹn dữ liệu
 */
public class HashUtils {

    // Kích thước bộ đệm đọc file tối ưu khớp với Chunk size mạng TCP (64 KB)
    public static final int BUFFER_SIZE = 64 * 1024;

    /**
     * Interface lắng nghe tiến độ băm file dung lượng lớn.
     */
    public interface HashProgressListener {
        void onProgress(long bytesRead, long totalBytes, int percent);
    }

    // =========================================================================
    // 1. CÁC HÀM BĂM MẢNG BYTE (CHUNK BĂM NHANH)
    // =========================================================================

    /**
     * Tính mã băm MD5 cho một đoạn byte trong mảng (dùng băm từng chunk dữ liệu khi gửi qua Socket).
     */
    public static String calculateMD5(byte[] data, int offset, int length) {
        return calculateHash(data, offset, length, "MD5");
    }

    /**
     * Tính mã băm MD5 cho toàn bộ mảng byte.
     */
    public static String calculateMD5(byte[] data) {
        if (data == null) return "";
        return calculateMD5(data, 0, data.length);
    }

    /**
     * Tính mã băm SHA-1 cho một đoạn byte trong mảng.
     */
    public static String calculateSHA1(byte[] data, int offset, int length) {
        return calculateHash(data, offset, length, "SHA-1");
    }

    /**
     * Tính mã băm SHA-1 cho toàn bộ mảng byte.
     */
    public static String calculateSHA1(byte[] data) {
        if (data == null) return "";
        return calculateSHA1(data, 0, data.length);
    }

    /**
     * Tính mã băm SHA-256 cho một đoạn byte trong mảng.
     */
    public static String calculateSHA256(byte[] data, int offset, int length) {
        return calculateHash(data, offset, length, "SHA-256");
    }

    /**
     * Tính mã băm SHA-256 cho toàn bộ mảng byte.
     */
    public static String calculateSHA256(byte[] data) {
        if (data == null) return "";
        return calculateSHA256(data, 0, data.length);
    }

    /**
     * Tính mã băm cho chuỗi văn bản (String) theo chuẩn UTF-8.
     */
    public static String calculateStringHash(String text, String algorithm) {
        if (text == null) return "";
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        return calculateHash(bytes, 0, bytes.length, algorithm);
    }

    /**
     * Hàm dùng chung tính băm cho đoạn byte theo thuật toán chỉ định.
     */
    public static String calculateHash(byte[] data, int offset, int length, String algorithm) {
        if (data == null || offset < 0 || length <= 0 || (offset + length) > data.length) {
            return "";
        }
        try {
            MessageDigest md = MessageDigest.getInstance(algorithm);
            md.update(data, offset, length);
            return bytesToHex(md.digest());
        } catch (NoSuchAlgorithmException e) {
            System.err.println("[HashUtils] Không hỗ trợ thuật toán " + algorithm + ": " + e.getMessage());
            return "";
        }
    }

    // =========================================================================
    // 2. CÁC HÀM BĂM TOÀN BỘ FILE (KIỂM TRA TOÀN VẸN FILE SAU KHI TRUYỀN)
    // =========================================================================

    /**
     * Tính mã băm MD5 cho toàn bộ file bằng luồng đọc byte.
     */
    public static String calculateFileMD5(File file) {
        return calculateFileHash(file, "MD5", null);
    }

    /**
     * Tính mã băm SHA-1 cho toàn bộ file bằng luồng đọc byte.
     */
    public static String calculateFileSHA1(File file) {
        return calculateFileHash(file, "SHA-1", null);
    }

    /**
     * Tính mã băm SHA-256 cho toàn bộ file bằng luồng đọc byte.
     */
    public static String calculateFileSHA256(File file) {
        return calculateFileHash(file, "SHA-256", null);
    }

    /**
     * Tính mã băm file có cập nhật tiến độ (dành cho file dung lượng lớn).
     */
    public static String calculateFileHash(File file, String algorithm, HashProgressListener listener) {
        if (file == null || !file.exists() || !file.isFile()) {
            System.err.println("[HashUtils] File không tồn tại hoặc không phải file hợp lệ: " + file);
            return "";
        }

        long totalBytes = file.length();
        // File rỗng (0 bytes) vẫn có mã hash chuẩn
        try (InputStream is = new FileInputStream(file)) {
            MessageDigest md = MessageDigest.getInstance(algorithm);
            byte[] buffer = new byte[BUFFER_SIZE];
            int read;
            long bytesRead = 0;

            while ((read = is.read(buffer)) != -1) {
                md.update(buffer, 0, read);
                bytesRead += read;
                if (listener != null && totalBytes > 0) {
                    int percent = (int) (bytesRead * 100 / totalBytes);
                    listener.onProgress(bytesRead, totalBytes, percent);
                }
            }
            return bytesToHex(md.digest());
        } catch (Exception e) {
            System.err.println("[HashUtils] Lỗi khi băm file theo " + algorithm + ": " + e.getMessage());
            return "";
        }
    }

    // =========================================================================
    // 3. TIỆN ÍCH CHUYỂN ĐỔI VÀ KIỂM TRA TOÀN VẸN
    // =========================================================================

    /**
     * Chuyển mảng byte sau khi băm sang chuỗi Hex định dạng chữ thường (lowercase).
     */
    public static String bytesToHex(byte[] bytes) {
        if (bytes == null) return "";
        StringBuilder sb = new StringBuilder(bytes.length * 2);
        for (byte b : bytes) {
            sb.append(Character.forDigit((b >> 4) & 0xF, 16));
            sb.append(Character.forDigit(b & 0xF, 16));
        }
        return sb.toString();
    }

    /**
     * So sánh 2 mã băm để kiểm tra tính toàn vẹn (không phân biệt hoa/thường).
     * Đảm bảo an toàn, từ chối nếu bất kỳ chuỗi nào null hoặc rỗng.
     */
    public static boolean checkIntegrity(String expectedHash, String actualHash) {
        if (expectedHash == null || actualHash == null) {
            return false;
        }
        String cleanExpected = expectedHash.trim();
        String cleanActual = actualHash.trim();
        if (cleanExpected.isEmpty() || cleanActual.isEmpty()) {
            return false;
        }
        return cleanExpected.equalsIgnoreCase(cleanActual);
    }

    /**
     * Kiểm tra nhanh tính toàn vẹn của một file so với mã hash kỳ vọng.
     */
    public static boolean verifyFileIntegrity(File file, String expectedHash, String algorithm) {
        if (expectedHash == null || expectedHash.trim().isEmpty()) {
            return false;
        }
        String actualHash = calculateFileHash(file, algorithm, null);
        return checkIntegrity(expectedHash, actualHash);
    }

    // =========================================================================
    // 4. HÀM MAIN KIỂM THỬ ĐỘC LẬP
    // =========================================================================

    public static void main(String[] args) {
        System.out.println("==================================================");
        System.out.println("   KIỂM THỬ HASHUTILS (NHIỆM VỤ 4 - TOÀN VẸN FILE)");
        System.out.println("==================================================");

        String sampleText = "P2P File Sharing Project - Network Programming 2026";
        byte[] sampleBytes = sampleText.getBytes(StandardCharsets.UTF_8);

        String md5 = calculateMD5(sampleBytes);
        String sha1 = calculateSHA1(sampleBytes);
        String sha256 = calculateSHA256(sampleBytes);

        System.out.println("Dữ liệu mẫu: \"" + sampleText + "\"");
        System.out.println("  - MD5   : " + md5);
        System.out.println("  - SHA-1 : " + sha1);
        System.out.println("  - SHA256: " + sha256);

        // Kiểm thử so sánh hash
        boolean matchSelf = checkIntegrity(sha1, sha1.toUpperCase());
        boolean matchWrong = checkIntegrity(sha1, "randomwronghash12345");
        boolean emptyCheck = checkIntegrity("", "");

        System.out.println("\nKiểm tra toàn vẹn:");
        System.out.println("  - Khớp chính nó (hoa/thường): " + (matchSelf ? "ĐÚNG (PASSED)" : "SAI"));
        System.out.println("  - Không khớp hash sai       : " + (!matchWrong ? "ĐÚNG (PASSED)" : "SAI"));
        System.out.println("  - Từ chối chuỗi rỗng         : " + (!emptyCheck ? "ĐÚNG (PASSED)" : "SAI"));
    }
}
