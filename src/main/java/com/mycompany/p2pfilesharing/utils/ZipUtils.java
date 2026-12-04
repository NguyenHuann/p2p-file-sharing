package com.mycompany.p2pfilesharing.utils;

import java.io.File;
import java.io.FileInputStream;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Collection;
import java.util.Collections;
import java.util.Enumeration;
import java.util.zip.ZipEntry;
import java.util.zip.ZipFile;
import java.util.zip.ZipInputStream;
import java.util.zip.ZipOutputStream;

/**
 * Tiện ích nén và giải nén thư mục phục vụ chia sẻ toàn bộ thư mục qua mạng P2P (ZipUtils).
 * Nhiệm vụ 4 - Xử lý nén/giải nén để gửi nguyên thư mục
 */
public class ZipUtils {

    public static final int BUFFER_SIZE = 64 * 1024;

    /**
     * Interface lắng nghe tiến độ nén / giải nén.
     */
    @FunctionalInterface
    public interface ZipProgressListener {
        /**
         * Được gọi khi bắt đầu xử lý một entry (file hoặc thư mục con).
         * @param currentEntry Tên entry hiện tại đang nén/giải nén
         * @param currentCount Thứ tự file hiện tại
         * @param totalCount Tổng số file ước tính
         */
        void onEntry(String currentEntry, int currentCount, int totalCount);

        /**
         * Được gọi định kỳ khi truyền byte dữ liệu nén/giải nén.
         */
        default void onProgress(long bytesProcessed, long totalBytes) {}
    }

    // =========================================================================
    // 1. CÁC HÀM NÉN (COMPRESSION)
    // =========================================================================

    /**
     * Nén một thư mục (hoặc file) thành file .zip.
     *
     * @param sourceFolder Thư mục hoặc file nguồn cần nén
     * @param zipFile      File .zip đích tạo ra
     * @throws IOException khi file không tồn tại hoặc lỗi đọc ghi đĩa
     */
    public static void zipFolder(File sourceFolder, File zipFile) throws IOException {
        zipFolder(sourceFolder, zipFile, null);
    }

    /**
     * Nén một thư mục thành file .zip kèm theo bộ lắng nghe tiến độ.
     */
    public static void zipFolder(File sourceFolder, File zipFile, ZipProgressListener listener) throws IOException {
        if (sourceFolder == null || !sourceFolder.exists()) {
            throw new IOException("[ZipUtils] Nguồn cần nén không tồn tại: " + (sourceFolder != null ? sourceFolder.getAbsolutePath() : "null"));
        }

        // Tạo thư mục cha của file zip đích nếu chưa tồn tại
        File parent = zipFile.getParentFile();
        if (parent != null && !parent.exists()) {
            parent.mkdirs();
        }

        String canonicalZipPath = zipFile.getCanonicalPath();

        try (FileOutputStream fos = new FileOutputStream(zipFile);
             ZipOutputStream zos = new ZipOutputStream(fos)) {

            // Đặt mức độ nén tối ưu cân bằng giữa tốc độ truyền mạng và kích thước
            zos.setLevel(java.util.zip.Deflater.DEFAULT_COMPRESSION);

            compressRecursive(sourceFolder, sourceFolder.getName(), zos, canonicalZipPath, listener, new int[]{0}, countFiles(sourceFolder));
        }
    }

    /**
     * Nén danh sách nhiều file / thư mục vào một file .zip chung.
     */
    public static void zipFiles(Collection<File> sourceFiles, File zipFile, ZipProgressListener listener) throws IOException {
        if (sourceFiles == null || sourceFiles.isEmpty()) {
            throw new IOException("[ZipUtils] Danh sách file cần nén trống.");
        }

        File parent = zipFile.getParentFile();
        if (parent != null && !parent.exists()) {
            parent.mkdirs();
        }

        String canonicalZipPath = zipFile.getCanonicalPath();
        int totalFiles = 0;
        for (File f : sourceFiles) {
            totalFiles += countFiles(f);
        }

        try (FileOutputStream fos = new FileOutputStream(zipFile);
             ZipOutputStream zos = new ZipOutputStream(fos)) {

            int[] counter = new int[]{0};
            for (File file : sourceFiles) {
                if (file.exists()) {
                    compressRecursive(file, file.getName(), zos, canonicalZipPath, listener, counter, totalFiles);
                }
            }
        }
    }

    /**
     * Hàm đệ quy duyệt qua các tầng thư mục để đưa từng phần tử vào ZipOutputStream.
     */
    private static void compressRecursive(File fileToZip, String entryPath, ZipOutputStream zos,
                                          String canonicalZipPath, ZipProgressListener listener,
                                          int[] counter, int totalCount) throws IOException {
        if (Thread.currentThread().isInterrupted()) throw new java.io.InterruptedIOException("Đã hủy nén thư mục");
        if (fileToZip == null || !fileToZip.exists()) {
            return;
        }
        if (java.nio.file.Files.isSymbolicLink(fileToZip.toPath())) throw new IOException("Không nén liên kết tượng trưng: " + fileToZip);

        // Phòng chống đệ quy nén chính file .zip đích nếu file zip được tạo bên trong thư mục nguồn
        if (fileToZip.getCanonicalPath().equals(canonicalZipPath)) {
            return;
        }

        counter[0]++;
        if (listener != null) {
            listener.onEntry(entryPath, counter[0], totalCount);
        }

        if (fileToZip.isDirectory()) {
            // Thư mục trong chuẩn ZIP phải kết thúc bằng dấu gạch chéo '/'
            String dirEntryName = entryPath.endsWith("/") ? entryPath : entryPath + "/";
            ZipEntry zipEntry = new ZipEntry(dirEntryName);
            zipEntry.setTime(fileToZip.lastModified());
            zos.putNextEntry(zipEntry);
            zos.closeEntry();

            File[] children = fileToZip.listFiles();
            if (children == null) throw new IOException("Không đọc được thư mục: " + fileToZip);
            java.util.Arrays.sort(children, java.util.Comparator.comparing(File::getName));
            for (File child : children) {
                compressRecursive(child, dirEntryName + child.getName(), zos, canonicalZipPath, listener, counter, totalCount);
            }
        } else {
            // Nén file thường
            ZipEntry zipEntry = new ZipEntry(entryPath);
            zipEntry.setTime(fileToZip.lastModified());
            zipEntry.setSize(fileToZip.length());
            zos.putNextEntry(zipEntry);

            byte[] buffer = new byte[BUFFER_SIZE];
            try (FileInputStream fis = new FileInputStream(fileToZip)) {
                int length;
                long bytesFileProcessed = 0;
                while ((length = fis.read(buffer)) >= 0) {
                    if (Thread.currentThread().isInterrupted()) throw new java.io.InterruptedIOException("Đã hủy nén thư mục");
                    zos.write(buffer, 0, length);
                    bytesFileProcessed += length;
                    if (listener != null) {
                        listener.onProgress(bytesFileProcessed, fileToZip.length());
                    }
                }
            }
            zos.closeEntry();
        }
    }

    // =========================================================================
    // 2. CÁC HÀM GIẢI NÉN (DECOMPRESSION)
    // =========================================================================

    /**
     * Giải nén toàn bộ file .zip vào thư mục chỉ định.
     *
     * @param zipFile File .zip nguồn cần giải nén
     * @param destDir Thư mục đích nhận các file giải nén ra
     * @throws IOException khi file zip lỗi hoặc phát hiện nguy cơ bảo mật Zip Slip
     */
    public static void unzip(File zipFile, File destDir) throws IOException {
        unzip(zipFile, destDir, null);
    }

    /**
     * Giải nén file .zip có cập nhật tiến độ.
     */
    public static void unzip(File zipFile, File destDir, ZipProgressListener listener) throws IOException {
        if (zipFile == null || !zipFile.exists() || !zipFile.isFile()) {
            throw new IOException("[ZipUtils] File zip nguồn không tồn tại: " + zipFile);
        }

        if (!destDir.exists() && !destDir.mkdirs()) {
            throw new IOException("[ZipUtils] Không thể tạo thư mục đích: " + destDir.getAbsolutePath());
        }

        byte[] buffer = new byte[BUFFER_SIZE];
        int count = 0;

        try (ZipInputStream zis = new ZipInputStream(new FileInputStream(zipFile))) {
            ZipEntry zipEntry = zis.getNextEntry();
            while (zipEntry != null) {
                if (Thread.currentThread().isInterrupted()) throw new java.io.InterruptedIOException("Đã hủy giải nén");
                count++;
                if (listener != null) {
                    listener.onEntry(zipEntry.getName(), count, -1);
                }

                // Bảo vệ chống lỗ hổng bảo mật Zip Slip Directory Traversal
                File newFile = createSecureFile(destDir, zipEntry);

                if (zipEntry.isDirectory()) {
                    if (!newFile.isDirectory() && !newFile.mkdirs()) {
                        throw new IOException("[ZipUtils] Không thể tạo thư mục con: " + newFile);
                    }
                } else {
                    File parent = newFile.getParentFile();
                    if (parent != null && !parent.isDirectory() && !parent.mkdirs()) {
                        throw new IOException("[ZipUtils] Không thể tạo thư mục cha: " + parent);
                    }

                    try (FileOutputStream fos = new FileOutputStream(newFile)) {
                        int len;
                        long entryBytes = 0;
                        while ((len = zis.read(buffer)) > 0) {
                            if (Thread.currentThread().isInterrupted()) throw new java.io.InterruptedIOException("Đã hủy giải nén");
                            fos.write(buffer, 0, len);
                            entryBytes += len;
                            if (listener != null) {
                                listener.onProgress(entryBytes, zipEntry.getSize());
                            }
                        }
                    }
                }

                zis.closeEntry();
                zipEntry = zis.getNextEntry();
            }
        }
    }

    /**
     * Kiểm tra và ngăn chặn lỗ hổng bảo mật Zip Slip (tấn công vượt cấp thư mục ../).
     */
    private static File createSecureFile(File destinationDir, ZipEntry zipEntry) throws IOException {
        File destFile = new File(destinationDir, zipEntry.getName());
        String destDirPath = destinationDir.getCanonicalPath();
        String destFilePath = destFile.getCanonicalPath();

        if (!destFilePath.startsWith(destDirPath + File.separator) && !destFilePath.equals(destDirPath)) {
            throw new IOException("[ZipUtils] CẢNH BÁO BẢO MẬT: Phát hiện đường dẫn độc hại trong file zip (Zip Slip): " + zipEntry.getName());
        }
        return destFile;
    }

    // =========================================================================
    // 3. TIỆN ÍCH KIỂM TRA VÀ HỖ TRỢ
    // =========================================================================

    /**
     * Kiểm tra xem một file có phải là file định dạng ZIP hợp lệ hay không.
     */
    public static boolean isZipFile(File file) {
        if (file == null || !file.exists() || !file.isFile() || file.length() < 4) {
            return false;
        }
        try (ZipFile zip = new ZipFile(file)) {
            return true;
        } catch (IOException e) {
            return false;
        }
    }

    /**
     * Đếm tổng số file/thư mục con bên trong một thư mục (dùng tính % tiến độ).
     */
    public static int countFiles(File file) {
        if (file == null || !file.exists()) return 0;
        if (java.nio.file.Files.isSymbolicLink(file.toPath())) return 0;
        if (file.isFile()) return 1;
        int count = 1; // bản thân thư mục
        File[] children = file.listFiles();
        if (children != null) {
            for (File child : children) {
                count += countFiles(child);
            }
        }
        return count;
    }

    // =========================================================================
    // 4. HÀM MAIN KIỂM THỬ ĐỘC LẬP
    // =========================================================================

    public static void main(String[] args) {
        System.out.println("==================================================");
        System.out.println("   KIỂM THỬ ZIPUTILS (NHIỆM VỤ 4 - NÉN & GIẢI NÉN)");
        System.out.println("==================================================");

        try {
            File tempTestDir = new File(System.getProperty("java.io.tmpdir"), "p2p_zip_test_" + System.currentTimeMillis());
            tempTestDir.mkdirs();

            // Tạo thư mục nguồn mẫu có cấu trúc lồng nhau
            File subDir = new File(tempTestDir, "sub_folder");
            subDir.mkdirs();
            File testFile1 = new File(tempTestDir, "hello.txt");
            File testFile2 = new File(subDir, "nested.txt");

            try (FileOutputStream fos1 = new FileOutputStream(testFile1);
                 FileOutputStream fos2 = new FileOutputStream(testFile2)) {
                fos1.write("Du lieu file 1 - P2P Sharing\n".getBytes());
                fos2.write("Du lieu file 2 - Nested Folder\n".getBytes());
            }

            File zipOutput = new File(tempTestDir, "archive.zip");
            System.out.println("[ZipUtils] Đang nén thư mục: " + tempTestDir.getName());
            zipFolder(tempTestDir, zipOutput, (entry, cur, total) -> {
                System.out.println("  -> Đang nén: " + entry + " (" + cur + "/" + total + ")");
            });

            System.out.println("[ZipUtils] Nén hoàn tất! Dung lượng file zip: " + zipOutput.length() + " bytes");
            System.out.println("[ZipUtils] Kiểm tra isZipFile: " + isZipFile(zipOutput));

            // Thử nghiệm giải nén
            File extractDir = new File(tempTestDir, "extracted");
            System.out.println("[ZipUtils] Đang giải nén vào: " + extractDir.getName());
            unzip(zipOutput, extractDir);

            System.out.println("[ZipUtils] Giải nén thành công! Kiểm tra file con:");
            File check1 = new File(extractDir, tempTestDir.getName() + "/hello.txt");
            File check2 = new File(extractDir, tempTestDir.getName() + "/sub_folder/nested.txt");
            System.out.println("  - hello.txt tồn tại: " + check1.exists() + " (size: " + check1.length() + ")");
            System.out.println("  - nested.txt tồn tại: " + check2.exists() + " (size: " + check2.length() + ")");

            // Dọn dẹp thư mục tạm
            deleteRecursive(tempTestDir);
            System.out.println("[ZipUtils] Đã dọn dẹp thư mục tạm sau kiểm thử thành công!");

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void deleteRecursive(File f) {
        if (f.isDirectory()) {
            File[] c = f.listFiles();
            if (c != null) {
                for (File child : c) deleteRecursive(child);
            }
        }
        f.delete();
    }
}
