# Kế hoạch thực hiện viết lại tầng TCP đơn giản (Đề 12)

> **Tài liệu thiết kế gốc:** [2026-12-08-simple-tcp-design.md](file:///d:/project/p2p-file-sharing/docs/superpowers/specs/2026-12-08-simple-tcp-design.md)
> **Nguyên tắc thực hiện:** Chia nhỏ theo từng bước, code Java tuần tự rõ ràng, chú thích tiếng Việt theo từng bước giao thức để dễ đọc và thuyết trình; giữ nguyên GUI ([MainFrameUI.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/gui/MainFrameUI.java)), UDP (`network/udp/*`), [HashUtils.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/utils/HashUtils.java), [ZipUtils.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/utils/ZipUtils.java) và [FileManifest.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/model/FileManifest.java).

---

## Tổng quan thay đổi file

| Hành động | File | Vai trò sau khi viết lại |
|---|---|---|
| **Xóa** | `network/tcp/TransferProtocol.java` | Gộp `PROTOCOL_VERSION`, timeout và hàm mở `Socket` vào `FileReceiver` |
| **Xóa** | `network/tcp/TransferControl.java` | Bỏ lớp cha phức tạp; dùng cờ `paused`/`cancelled` trực tiếp |
| **Xóa** | `network/tcp/PartialFile.java` | Thay bằng file `.part` + `.offset` đơn giản ngay trong `FileReceiver` |
| **Viết lại** | [FileReceiver.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/network/tcp/FileReceiver.java) | TCP Server đa luồng: `PUSH`, `SEARCH`, `CHUNK`, `MESSAGE` + hàm hoàn tất file dùng chung |
| **Viết lại** | [FileSender.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/network/tcp/FileSender.java) | TCP Client gửi file 1-1 theo mảnh 64 KB, SHA-1, `offset` resume, pause/resume, retry |
| **Viết gọn** | [SharedFileRegistry.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/network/tcp/SharedFileRegistry.java) | Nén thư mục tạm, công bố danh sách, tìm kiếm và đọc mảnh từ `RandomAccessFile` |
| **Viết gọn** | [PeerClient.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/network/tcp/PeerClient.java) | Gửi `SEARCH`, `MESSAGE` và kèm `CancelFlag` hủy tìm nguồn |
| **Viết lại** | [MultiSourceDownloader.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/network/tcp/MultiSourceDownloader.java) | Tải song song tối đa 4 luồng theo hàng đợi mảnh, ghi `RandomAccessFile` |
| **Cập nhật nhỏ** | [AppController.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/AppController.java) | Thay `TransferControl` bằng `PeerClient.CancelFlag` |
| **Cập nhật 1 dòng** | [GuiRegressionTest.java](file:///d:/project/p2p-file-sharing/src/test/java/com/mycompany/p2pfilesharing/GuiRegressionTest.java) | Đổi `TransferProtocol.VERSION` sang `FileReceiver.PROTOCOL_VERSION` |
| **Viết lại** | [TransferIntegrationTest.java](file:///d:/project/p2p-file-sharing/src/test/java/com/mycompany/p2pfilesharing/TransferIntegrationTest.java) | Kiểm thử toàn bộ tính năng theo giao thức đơn giản mới |

---

## Chi tiết từng bước thực hiện

### Bước 1: Dọn các lớp cũ dư thừa
- Xóa 3 file trong `src/main/java/com/mycompany/p2pfilesharing/network/tcp/`:
  - `TransferProtocol.java`
  - `TransferControl.java`
  - `PartialFile.java`
- *(Lưu ý thực tế)*: thực hiện xóa sau hoặc cùng lúc với Bước 2–6 để project biên dịch lại ngay trong một lượt.

---

### Bước 2: Viết lại `FileReceiver.java` (TCP Server + `PUSH` dùng `offset`)
File: [FileReceiver.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/network/tcp/FileReceiver.java)

1. **Hằng số & tiện ích dùng chung (thay cho `TransferProtocol`):**
   - `public static final String PROTOCOL_VERSION = "P2P/SIMPLE";`
   - `public static final int DEFAULT_PORT = 9000, CHUNK_SIZE = FileManifest.CHUNK_SIZE;` (`64 * 1024`)
   - `public static final int CONNECT_TIMEOUT = 5_000, READ_TIMEOUT = 30_000, FINALIZE_TIMEOUT = 120_000;`
   - `public static Socket connect(String ip, int port)` (mở socket với `CONNECT_TIMEOUT` và `READ_TIMEOUT`, đóng socket nếu lỗi).
   - `public static void sendCommand(DataOutputStream out, String command)` (ghi `PROTOCOL_VERSION` và `command`).
2. **Giữ nguyên API giao tiếp với `AppController`:**
   - Giữ interface `FileReceiverListener` (`onStart`, `onProgress`, `onPaused`, `onResumed`, `onCompleted`, `onStopped`, `onError`, `onFinished`).
   - Giữ các constructor và setter: `setListener`, `setRegistry`, `setMessageListener`, `setReceiveAllowed`, `setSaveDirectory`, `getSaveDirectory`, `getPort`, `isRunning`, `isReceiving`, `isPaused`, `start`, `pause`, `resume`, `cancelCurrentTransfer`, `stop`.
3. **Điều phối kết nối trong `handleClient(Socket)`:**
   - Đọc `version = in.readUTF()`. Nếu khác `PROTOCOL_VERSION` -> ném lỗi đóng kết nối.
   - Đọc `command = in.readUTF()` và phân nhánh rõ ràng:
     - `"PUSH"` -> `receiveFile(socket, in, out)`
     - `"SEARCH"` -> `handleSearch(in, out)`
     - `"CHUNK"` -> `handleChunk(in, out)`
     - `"MESSAGE"` -> `handleMessage(socket, in, out)`
     - mặc định -> trả `"ERROR: Lệnh không hợp lệ"`.
4. **Luồng `receiveFile(...)` (nhận trực tiếp 1-1 bằng `RandomAccessFile` + `.offset`):**
   - Đọc header: `senderName`, `fileName`, `size`, `sha1`, `folderName`.
   - Kiểm tra hợp lệ: `size >= 0`, `FileManifest.validateName(fileName)`, `FileManifest.validHash(sha1)`, nếu `!folderName.isEmpty()` kiểm tra `FileManifest.validateName(folderName)`. Sai -> gửi `"ERROR: ..."` và return.
   - Kiểm tra quyền nhận 1 phiên tại một thời điểm (`receiveLock` + `receiveAllowed`): nếu đang bận -> gửi `"BUSY: Đang nhận một file khác"` và return.
   - Chuẩn bị thư mục tạm `<saveDirectory>/.p2p-partials` và khóa file:
     - `key = sha1 + "-" + size + "-" + HashUtils.calculateStringHash(fileName, "SHA-1")`
     - `partFile = partialsDir.resolve(key + ".part")`
     - `offsetFile = partialsDir.resolve(key + ".offset")`
   - **Đọc trạng thái resume (`readSavedOffset`):**
     - Đọc `.offset` (gồm `fileName`, `size`, `sha1`, `folderName`, `offset`).
     - Chỉ chấp nhận `offset` nếu khớp cả 4 thông tin, `Files.size(partFile) == offset`, `0 <= offset <= size`, và `(offset == size || offset % CHUNK_SIZE == 0)`. Ngược lại reset `offset = 0`, cắt/tạo mới `.part` kích thước 0 và lưu `offset = 0`.
   - Gửi `"READY"` + `out.writeLong(offset)` + `flush()` và gọi `listener.onStart(...)`.
   - **Vòng lặp nhận mảnh với `try (RandomAccessFile raf = new RandomAccessFile(partFile.toFile(), "rw"))`:**
     - Đọc `int index = in.readInt()`.
     - Nếu `index == -1` (kết thúc truyền):
       - Kiểm tra `waitIfPaused()`. Nếu bị hủy -> gửi `"CANCELLED"`, báo `onStopped`, thoát.
       - Thoát vòng lặp và **đóng `raf` trước khi hoàn tất file** (bắt buộc trên Windows để di chuyển/xóa `.part` không bị khóa file).
       - Gọi `File saved = finalizeReceivedFile(...)`, gửi `"SUCCESS"`, gọi `listener.onCompleted(...)`, return.
     - Kiểm tra `index == (int) (offset / CHUNK_SIZE)`, `length == expectedChunkLength(size, offset)` và đọc `chunkHash = in.readUTF()`, `bytes = new byte[length]; in.readFully(bytes);`.
     - Kiểm tra `HashUtils.checkIntegrity(chunkHash, HashUtils.calculateSHA1(bytes))`. Sai -> ném `IOException("Mã băm mảnh dữ liệu không khớp")`.
     - Kiểm tra `waitIfPaused()`. Nếu bị hủy -> gửi `"CANCELLED"`, báo `onStopped`, thoát.
     - `raf.seek(offset); raf.write(bytes);`
     - Cập nhật `offset += length`, ghi `offset` xuống `offsetFile` (`writeSavedOffset`), gửi `"OK"`, gọi `listener.onProgress(...)` mỗi 150ms hoặc khi đủ file.
   - **Hàm dùng chung cho cả `FileReceiver` và `MultiSourceDownloader`:**
     - `static File finalizeReceivedFile(Path partFile, Path offsetFile, File saveDir, String fileName, long size, String sha1, String folderName, BooleanSupplier cancelled)`:
       1. Kiểm tra `HashUtils.verifyFileIntegrity(partFile.toFile(), sha1, "SHA-1")`; nếu sai, xóa `partFile` và `offsetFile` rồi ném `IOException("Mã băm toàn file không khớp")`.
       2. Nếu `!folderName.isEmpty()`: giải nén vào thư mục tạm bằng `ZipUtils.unzip`, kiểm tra bên trong đúng 1 thư mục `folderName`, chọn tên đích không trùng (`availableName`), di chuyển sang `saveDir` và xóa `.part` + thư mục tạm.
       3. Nếu file thường: nếu `saveDir/fileName` đã tồn tại và trùng `sha1`, giữ nguyên file đích và xóa `.part`; ngược lại di chuyển `.part` sang `availableName(saveDir/fileName)`.
       4. Xóa `offsetFile` nếu tồn tại và trả về `File` đích.
     - `static void deleteTree(Path path)`: xóa đệ quy thư mục cache/staging.

---

### Bước 3: Viết lại `FileSender.java` (TCP Client gửi file 1-1)
File: [FileSender.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/network/tcp/FileSender.java)

1. **Giữ nguyên API với `AppController` và tests:**
   - Giữ đủ 4 constructor (`(ip, port, file)`, `(ip, port, file, name)`, `(ip, port, file, name, listener)`, `(ip, port, prepared, name, listener)`).
   - Giữ `FileSenderListener`, `start()`, `run()`, `pause()`, `resume()`, `stop()`, `isPaused()`, `isCancelled()`, `isRunning()`, `getBytesSent()`, `getTotalBytes()`, `getFileToSend()`.
2. **Chuẩn bị metadata trước khi gửi:**
   - Nếu nhận từ `SharedFileRegistry.Prepared`: dùng `file`, `fileName`, `size`, `sha1`, `folderName` từ `manifest`.
   - Nếu nhận trực tiếp `File`: kiểm tra `file.isFile()`, tính `sha1 = HashUtils.calculateFileSHA1(file)` (kiểm tra `!sha1.isEmpty()`), `folderName = ""`.
3. **Vòng lặp thử kết nối lại (`MAX_RETRIES = 3`):**
   - Gọi `sendOnce()`.
   - Nếu gặp `IOException` không phải `ProtocolFailure` và `!cancelled`: báo `onRetrying`, chờ `(attempt + 1) * 500` ms, gọi `waitIfPaused()` (không tự reconnect khi đang pause), rồi thử lại.
4. **Chi tiết `sendOnce()`:**
   - Mở `socket = FileReceiver.connect(targetIp, targetPort)` và lưu vào `activeSocket` để `stop()` đóng ngay.
   - Gửi: `FileReceiver.sendCommand(out, "PUSH")`, `senderPeerName`, `fileName`, `size`, `sha1`, `folderName`, `flush()`.
   - Đọc phản hồi: nếu không phải `"READY"` -> ném `ProtocolFailure(status)` (riêng `"BUSY..."` ném `IOException` thường để có thể retry nhẹ nếu máy nhận vừa xong phiên trước).
   - Đọc `long offset = in.readLong()`, kiểm tra hợp lệ (`0 <= offset <= size` và `offset == size || offset % CHUNK_SIZE == 0`).
   - Gọi `listener.onStart(fileName, size, offset)`.
   - Mở `RandomAccessFile(fileToSend, "r")`:
     - `long pos = offset; int index = (int) (offset / CHUNK_SIZE);`
     - Trong vòng lặp `while (pos < size)`:
       - Gọi `waitIfPaused()` (dùng `pauseLock.wait(500)`). Nếu `cancelled` -> dừng sạch.
       - Đọc `len = (int) Math.min(CHUNK_SIZE, size - pos)` byte từ `raf.seek(pos)`.
       - Tính `chunkHash = HashUtils.calculateSHA1(buffer, 0, len)`.
       - Ghi `index`, `len`, `chunkHash`, `buffer[0..len]`, `flush()`.
       - Đọc `reply = in.readUTF()`: nếu `"CANCELLED"` thì đánh dấu `cancelled = true` và dừng; nếu khác `"OK"` thì ném `ProtocolFailure`.
       - Tăng `pos += len; index++; bytesSent = pos;` và cập nhật `onProgress(...)` mỗi 150ms hoặc khi xong.
   - Sau vòng lặp: ghi `out.writeInt(-1); out.flush();`, đặt `socket.setSoTimeout(FileReceiver.FINALIZE_TIMEOUT)` và đọc phản hồi cuối chờ `"SUCCESS"` (nếu `"CANCELLED"` -> đánh dấu `cancelled = true`).

---

### Bước 4: Viết gọn `SharedFileRegistry.java` và `PeerClient.java`
1. [SharedFileRegistry.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/network/tcp/SharedFileRegistry.java):
   - Giữ nguyên phương thức `prepare`, `publish`, `search`, `chunk`, `manifest`, `dispose`, `close`.
   - Thay `PartialFile.deleteOwnedTree(cache)` bằng `FileReceiver.deleteTree(cache)`.
   - Viết lại sáng sủa, tách dòng rõ ràng, thêm chú thích tiếng Việt giải thích cơ chế nén thư mục tạm và đọc mảnh bằng `RandomAccessFile`.
2. [PeerClient.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/network/tcp/PeerClient.java):
   - Thêm lớp tĩnh gọn `public static final class CancelFlag` (`cancel()`, `isCancelled()`, `track(Socket)`, `release(Socket)`) thay cho `TransferControl` khi tìm nguồn.
   - `search(Peer, String keyword)` và `search(Peer, String keyword, CancelFlag cancel)`: dùng `FileReceiver.connect` + `FileReceiver.sendCommand(out, "SEARCH")`, đọc danh sách `FileManifest`.
   - `sendMessage(Peer, String sender, String text)`: gửi `"MESSAGE"`, chờ `"SUCCESS"`.

---

### Bước 5: Viết lại `MultiSourceDownloader.java` (Hoàng + chunk Huân)
File: [MultiSourceDownloader.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/network/tcp/MultiSourceDownloader.java)

1. Giữ constructor `MultiSourceDownloader(List<SharedFile> files, File directory, FileReceiver.FileReceiverListener listener)` và các phương thức `run()`, `pause()`, `resume()`, `stop()`, `isPaused()`, `getUsedSources()`.
2. Quản lý trạng thái ngay trong lớp (`paused`, `cancelled`, `pauseLock`, `openSockets` `ConcurrentHashMap.newKeySet()`).
3. Quy trình trong `run()`:
   - Tạo file tạm `<saveDir>/.p2p-partials/multi-<id>.part` và đặt kích thước `raf.setLength(manifest.size())` bằng `RandomAccessFile`.
   - Tạo hàng đợi `ConcurrentLinkedQueue<Integer>` chứa các chỉ số `0 .. manifest.chunkCount() - 1`.
   - Tạo pool tối đa `Math.min(4, chunkCount)` worker:
     - Mỗi worker lấy 1 `index`, chờ nếu đang pause (`waitIfPaused()`).
     - Gọi `fetchChunk(index)`: xoay vòng qua `sources` tối đa 2 lượt, kết nối TCP gửi `"CHUNK"` + `(manifest.id(), index)`, nhận `(actualIndex, length, chunkHash, bytes)`.
     - Kiểm tra `HashUtils.calculateSHA1(bytes)` khớp cả `chunkHash` và `manifest.chunkHashes().get(index)`. Nếu lỗi/peer offline thì tự chuyển sang peer khác.
     - Ghi mảnh vào `raf` tại `(long) index * manifest.chunkSize()` trong khối `synchronized (writeLock)`.
     - Cập nhật tiến độ `onProgress(...)` theo số byte đã tải xong.
   - **Đóng `raf` trước khi hoàn tất**, rồi gọi `FileReceiver.finalizeReceivedFile(...)` để kiểm tra SHA-1 toàn file và giải nén (nếu là thư mục).
   - Trong `finally`: nếu bị hủy hoặc lỗi, xóa file `.part` tạm để không để rác, đóng pool & socket, rồi gọi `onCompleted` / `onStopped` / `onError` và `onFinished()`.

---

### Bước 6: Cập nhật `AppController.java` và `GuiRegressionTest.java`
1. [AppController.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/AppController.java):
   - Đổi `private volatile TransferControl downloadPreparation;` -> `private volatile PeerClient.CancelFlag downloadPreparation;`.
   - Trong `onDownloadRequested(...)`: khởi tạo `PeerClient.CancelFlag preparation = new PeerClient.CancelFlag();`, kiểm tra `preparation.isCancelled()`, gọi `PeerClient.search(peer, ..., preparation)`, và trong `onStop(2)` / `close()` gọi `preparation.cancel()`.
   - Giữ nguyên toàn bộ phần còn lại để không ảnh hưởng UI.
2. [GuiRegressionTest.java](file:///d:/project/p2p-file-sharing/src/test/java/com/mycompany/p2pfilesharing/GuiRegressionTest.java):
   - Tại dòng 143 (`cancellingWhileDiscoveringSourcesReleasesReceiveSlot`), đổi `TransferProtocol.VERSION` -> `FileReceiver.PROTOCOL_VERSION`.

---

### Bước 7: Viết lại `TransferIntegrationTest.java` và kiểm chứng toàn dự án
File: [TransferIntegrationTest.java](file:///d:/project/p2p-file-sharing/src/test/java/com/mycompany/p2pfilesharing/TransferIntegrationTest.java)

1. Viết lại các ca kiểm thử tích hợp rõ ràng theo giao thức mới `"P2P/SIMPLE"`, bao phủ đủ mọi chức năng Đề 12:
   - Truyền file rỗng (0 byte) và file nhị phân lớn hơn 1 MB.
   - Từ chối mảnh sai SHA-1 và từ chối file sai SHA-1 toàn file (không báo hoàn tất, không tạo file đích).
   - Từ chối metadata lỗi/rỗng gửi qua socket thô.
   - Tiếp tục gửi (`offset` resume) bằng `RandomAccessFile` sau khi ngắt kết nối hoặc khởi động lại `FileReceiver`.
   - Tự động kết nối lại ở `FileSender` khi rớt kết nối giữa chừng (qua proxy test).
   - Giữ an toàn file có sẵn cùng tên bằng hậu tố `(1)` khi khác nội dung.
   - Pause/Resume ở `FileSender` và `FileReceiver` (trong giới hạn `READ_TIMEOUT`).
   - Hủy phiên nhận (`cancelCurrentTransfer`) không đóng `ServerSocket`, lượt gửi sau vẫn nhận bình thường.
   - Gửi/nhận thư mục có thư mục con rỗng, file ẩn và tự giải nén, không ghi đè file `.zip` sẵn cạnh nguồn.
   - Tìm kiếm thật (`SEARCH`), tải phân tán song song từ 2 peer (`CHUNK`), tự chuyển nguồn khi có 1 nguồn hỏng dữ liệu và 1 nguồn offline, pause/cancel ở tải đa nguồn.
   - Gửi tin nhắn (`MESSAGE`) và xử lý lỗi từ chối kết nối.
2. **Lệnh nghiệm thu sau khi viết xong:**
   - Chạy `mvn clean verify` (hoặc `mvn test`) để đảm bảo biên dịch sạch trên Java 21, chạy qua `DiscoveryAndValidationTest`, `GuiRegressionTest`, `TransferIntegrationTest` và đóng gói JAR.
   - Kiểm tra `git diff --check` và chạy thử 2–3 instance bằng `java -jar` để xác nhận giao diện Swing, UDP discovery, gửi 1-1, pause/resume, tìm kiếm, tải đa nguồn và nhắn tin hoạt động thực tế.
