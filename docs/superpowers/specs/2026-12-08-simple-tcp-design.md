# Thiết kế viết lại tầng TCP đơn giản (Đề 12 — P2P File Sharing)

## 1. Bối cảnh và mục đích

Ứng dụng hiện tại đã chạy đầy đủ tính năng theo giao thức `P2P/2`, nhưng phần xử lý TCP (`network/tcp/`) hiện trải dài trên 8 lớp (`TransferProtocol`, `TransferControl`, `FileSender`, `FileReceiver`, `PartialFile`, `MultiSourceDownloader`, `PeerClient`, `SharedFileRegistry`) cùng nhiều kỹ thuật nâng cao viết gộp (luồng heartbeat `ScheduledExecutorService`, bitmap `BitSet`, hoán đổi file nguyên tử, lớp cơ sở quản lý socket). Điều này khiến Huân khó đọc hiểu sâu để trình bày trước giảng viên.

Mục tiêu của thiết kế này là **viết lại toàn bộ tầng TCP thật ngắn gọn, mạch lạc, tuần tự, dễ hiểu để trình bày**, đồng thời **đáp ứng 100% yêu cầu bắt buộc của Đề 12** và **tương thích với phần việc của cả nhóm**:
- **Huân (TCP lõi & toàn vẹn dữ liệu):** `Socket` / `ServerSocket`, chia mảnh 64 KB, kiểm tra hash SHA-1 cho từng mảnh và toàn file, Pause/Resume dùng `RandomAccessFile` + lưu `offset`.
- **Ngân (GUI):** giữ nguyên [MainFrameUI.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/gui/MainFrameUI.java), các nút gửi/nhận, tạm dừng/dừng, tìm kiếm file, tải đa nguồn, nhắn tin và cài đặt.
- **Quân (UDP Discovery):** giữ nguyên cơ chế phát/nhận `PEER|TênMáy|IP|PortTCP`.
- **Hoàng (Đa nguồn, thư mục ZIP, ngoại lệ):** giữ nguyên tải đa nguồn song song, nén/giải nén thư mục qua `ZipUtils` và báo lỗi về GUI.

---

## 2. Mục tiêu, ngoài phạm vi và giới hạn an toàn

### Mục tiêu (Goals)
1. Rút gọn gói `network/tcp` từ **8 lớp xuống còn 5 lớp rõ vai trò**: `FileSender`, `FileReceiver`, `PeerClient`, `MultiSourceDownloader`, `SharedFileRegistry` (xóa `TransferProtocol`, `TransferControl`, `PartialFile`).
2. Luồng truyền 1-1 (`PUSH`) đi theo mô hình `offset` tuần tự: máy nhận lưu file `.part` + file `.offset` bằng `RandomAccessFile` và báo lại vị trí byte đã nhận để máy gửi `seek(offset)` gửi tiếp.
3. Giữ đầy đủ 4 lệnh trên TCP Server (`PUSH`, `SEARCH`, `CHUNK`, `MESSAGE`) để đáp ứng đầy đủ tính năng mở rộng của Đề 12 (**tìm kiếm file, phân tán dữ liệu, giao diện đồ họa**) và nhắn tin.
4. Code viết tường minh (mỗi hàm một việc, không nhồi nhiều lệnh trên một dòng, không luồng heartbeat phức tạp, có chú thích tiếng Việt theo từng bước giao thức).

### Ngoài phạm vi (Non-goals)
- Không sửa giao diện NetBeans/Swing ([MainFrameUI.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/gui/MainFrameUI.java), `MainFrameUI.form`), không sửa gói UDP (`network/udp/*`), [HashUtils.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/utils/HashUtils.java), [ZipUtils.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/utils/ZipUtils.java), [Peer.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/model/Peer.java), [AppSettings.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/model/AppSettings.java).
- Không lưu trạng thái từng mảnh rời rạc (`BitSet`) xuống đĩa cho tải đa nguồn; tải đa nguồn chỉ hỗ trợ tạm dừng/tiếp tục trong lúc ứng dụng đang chạy. Nếu tắt hẳn ứng dụng khi tải đa nguồn chưa xong thì lần sau tải lại từ đầu (chế độ gửi/nhận trực tiếp `PUSH` vẫn resume từ `offset` trên đĩa qua các lần khởi động lại).
- Không thêm server trung tâm hay thư viện bên thứ ba.

### Ràng buộc chống lỗi (Anti-goals)
- Không đánh mất bất kỳ ý nào của Đề 12 (P2P trực tiếp, khám phá mạng, tìm kiếm file, phân tán dữ liệu đa nguồn, giao diện đồ họa).
- Không đưa file dở dang hoặc sai mã SHA-1 thành file kết quả trong thư mục nhận.
- Không ghi đè file có sẵn ở thư mục nhận nếu nội dung khác nhau (đổi tên thành `ten (1).ext`, ...).
- Hủy một lượt nhận không được đóng `ServerSocket` chính của ứng dụng.

---

## 3. Các phương án đã cân nhắc

1. **Phương án 1 — Tinh gọn cấu trúc nhưng vẫn giữ bitmap và giao thức phức tạp:** Giảm bớt một số lớp nhưng vẫn giữ `BitSet` `.state` và cơ chế phục hồi đa mảnh rời rạc. Bị loại vì logic lưu trạng thái vẫn khó giải thích hơn cơ chế `offset` tuần tự trong bảng phân công.
2. **Phương án 2 thuần (chỉ giữ gửi/nhận 1-1):** Bỏ hẳn `SEARCH`, `CHUNK` và `MultiSourceDownloader`. Bị loại vì Đề 12 bắt buộc phải có **Tìm kiếm file** và **Phân tán dữ liệu**, đồng thời các nút Tìm kiếm / Tải file trên GUI sẽ không hoạt động.
3. **Phương án 2 bản đủ Đề 12 (Được chọn):** Gom phần TCP còn 5 lớp cực gọn. Phần gửi/nhận 1-1 (`PUSH`) dùng `offset` tuần tự + `RandomAccessFile` + `.part`/`.offset` rất dễ trình bày; phần mở rộng (`SEARCH`, `CHUNK`, `MESSAGE`, `MultiSourceDownloader`) giữ nguyên đầy đủ trên cùng `FileReceiver` nhưng viết lại ngắn gọn, dùng hàng đợi mảnh trên RAM thay cho `BitSet` lưu đĩa.
4. **Phương án 3 — Chỉ format lại code `P2P/2` hiện tại:** Giữ nguyên kiến trúc 8 lớp và mọi cơ chế nâng cao. Bị loại vì số lớp và độ phức tạp thiết kế vẫn lớn khi trình bày.

---

## 4. Kiến trúc và luồng hoạt động mới

### 4.1. Ràng buộc tương thích với phần còn lại của dự án
- [AppController.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/AppController.java) vẫn đóng vai trò điều phối giữa `MainFrameUI` (`MainFrameListener`) với UDP và TCP:
  - Slot 1 cho chiều gửi (`FileSender`), Slot 2 cho chiều nhận (`FileReceiver`) hoặc tải đa nguồn (`MultiSourceDownloader`).
  - Việc chuẩn bị/nén thư mục vẫn chạy nền qua `SharedFileRegistry`, không chạy trên EDT.
- Giữ [FileManifest.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/model/FileManifest.java) và [SharedFile.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/model/SharedFile.java) ở `model/` để không phải sửa [MainFrameUI.java](file:///d:/project/p2p-file-sharing/src/main/java/com/mycompany/p2pfilesharing/gui/MainFrameUI.java) và giữ tương thích với `DiscoveryAndValidationTest`.

### 4.2. Danh sách 5 lớp trong `network/tcp/`

1. **`FileSender` (TCP Client gửi file 1-1 — Huân):**
   - Kết nối `Socket` tới `(targetIp, targetPort)` với `CONNECT_TIMEOUT = 5_000` ms, `READ_TIMEOUT = 30_000` ms.
   - Mở đầu gửi: `PROTOCOL_VERSION`, `"PUSH"`, `senderPeerName`, `fileName`, `size`, `sha1`, `folderName`.
   - Đọc phản hồi: nếu `"BUSY: ..."` hoặc `"ERROR: ..."` thì báo lỗi và dừng; nếu `"READY"` thì đọc `long offset`.
   - Dùng `RandomAccessFile` `seek(offset)`, đọc từng mảnh `64 KB` (`64 * 1024`), tính `chunkSha1 = HashUtils.calculateSHA1(bytes)`, gửi `(index, length, chunkSha1, bytes)` và chờ `"OK"`.
   - Nếu gặp lỗi kết nối mạng (không phải bị hủy hay lỗi giao thức từ máy nhận), chờ hết trạng thái tạm dừng nếu đang pause rồi tự thử kết nối lại tối đa **3 lần**; ở mỗi lần kết nối mới, máy nhận trả về `offset` mới nhất nên máy gửi tiếp tục ngay từ vị trí đó.
   - Khi hết file, gửi `index = -1`, tạm tăng thời gian chờ đọc lên `120_000` ms để máy nhận kiểm tra SHA-1 toàn file và giải nén, chờ `"SUCCESS"`.
   - **Pause / Resume / Stop:** dùng `volatile boolean paused`, `volatile boolean cancelled`, `pauseLock.wait(500)` và đóng `Socket` hiện tại khi gọi `stop()`.

2. **`FileReceiver` (TCP Server đa luồng — Huân + đầu mối lệnh cho team):**
   - Mở `ServerSocket(port)`, lắng nghe kết nối trong vòng lặp và giao mỗi `Socket` cho `ExecutorService`.
   - Đọc `PROTOCOL_VERSION` và `command`, xử lý theo `switch`:
     - **`"PUSH"`**: Chỉ nhận 1 phiên `PUSH` tại một thời điểm (`receiveAllowed` + `receiveLock`). Đọc thông tin file (`fileName`, `size`, `sha1`, `folderName`), kiểm tra `size >= 0`, `FileManifest.validateName(fileName)`, `FileManifest.validHash(sha1)` và `FileManifest.validateName(folderName)` nếu là thư mục. Kiểm tra cặp file `<key>.part` và `<key>.offset` (với `key = sha1 + "-" + size + "-" + HashUtils.calculateStringHash(fileName, "SHA-1")`) trong `<saveDir>/.p2p-partials`:
       - Nếu file `.offset` khớp `(fileName, size, sha1, folderName)` và kích thước file `.part` trên đĩa đúng bằng `savedOffset` (hợp lệ với bội số `64 KB` hoặc bằng `size`) thì dùng lại `offset = savedOffset`; ngược lại xóa/ghi đè tạo mới với `offset = 0`.
       - Trả `"READY"` + `offset`.
       - Vòng lặp đọc `index`:
         - `index == -1`: kiểm tra `offset == size`, dùng hàm hoàn tất dùng chung (`finalizeReceivedFile`) để kiểm tra SHA-1 toàn file qua `HashUtils.verifyFileIntegrity(partFile, sha1, "SHA-1")`; nếu là thư mục (`!folderName.isEmpty()`) thì giải nén qua `ZipUtils.unzip` vào thư mục tạm rồi chuyển ra `<saveDir>/<folderName>` (tự thêm `(1)`, `(2)` nếu trùng); nếu là file thường thì chuyển ra `<saveDir>/<fileName>` (giữ file cũ nếu khác nội dung, hoặc xóa `.part` nếu đã có sẵn file trùng SHA-1). Xóa file `.offset`, gửi `"SUCCESS"`.
         - Mảnh dữ liệu `(index, length, chunkSha1, bytes)`: kiểm tra `index` đúng mảnh tiếp theo (`offset / 65536`) và độ dài khớp; kiểm tra `HashUtils.calculateSHA1(bytes).equals(chunkSha1)`. Nếu sai -> gửi `"ERROR: ..."` và dừng (không tăng `offset`). Nếu đúng -> kiểm tra trạng thái Pause/Cancel -> ghi nối vào `.part` tại vị trí `offset` bằng `RandomAccessFile`, ghi cập nhật `offset` mới vào file `.offset`, rồi trả `"OK"`.
       - Nếu người dùng bấm hủy (`cancelCurrentTransfer()`), đặt cờ hủy, đánh thức `pauseLock` và trả `"CANCELLED"` ở ranh giới đọc mảnh kế tiếp (không đóng `ServerSocket`).
     - **`"SEARCH"`**: đọc `keyword`, lấy danh sách từ `SharedFileRegistry.search(keyword)`, trả `"READY"` + số lượng + từng `FileManifest`.
     - **`"CHUNK"`**: đọc `(fileId, index)`, lấy dữ liệu mảnh từ `SharedFileRegistry.chunk(fileId, index)` (đọc bằng `RandomAccessFile`), tính SHA-1 mảnh, gửi `"READY"` + `(index, length, chunkSha1, bytes)`.
     - **`"MESSAGE"`**: đọc `(senderName, text)`, gọi `messageListener` đẩy lên GUI và trả `"SUCCESS"`.

3. **`SharedFileRegistry` (Quản lý file/thư mục đang chia sẻ):**
   - Giữ cấu trúc đơn giản như hiện tại: nén thư mục bằng `ZipUtils.zipFolder` vào thư mục cache tạm, tạo `FileManifest`, phục vụ `search(keyword)` và đọc từng mảnh `chunk(id, index)` bằng `RandomAccessFile`.

4. **`PeerClient` (Client TCP cho tác vụ ngắn):**
   - Gửi yêu cầu `"SEARCH"` tới một `Peer` và trả về `List<SharedFile>`.
   - Gửi yêu cầu `"MESSAGE"` tới một `Peer` và chờ `"SUCCESS"`.
   - Hỗ trợ hủy socket đang chờ tìm nguồn nếu người dùng bấm Dừng trong lúc đang tìm nguồn tải đa nguồn.

5. **`MultiSourceDownloader` (Tải phân tán đa nguồn — Hoàng kết hợp chunk của Huân):**
   - Nhận danh sách `SharedFile` có cùng `size` và `sha1` từ nhiều peer.
   - Tạo file `.part` tạm trong `<saveDir>/.p2p-partials`, dùng `RandomAccessFile.setLength(size)`.
   - Đưa chỉ số các mảnh `0 .. chunkCount - 1` vào `ConcurrentLinkedQueue<Integer>`.
   - Tạo tối đa **4 luồng** (`ExecutorService`), mỗi luồng lấy một `index`, xoay vòng các peer nguồn để gọi `"CHUNK"`, kiểm tra SHA-1 mảnh (`HashUtils.calculateSHA1(bytes)` khớp cả `chunkSha1` máy gửi trả về và `manifest.chunkHashes().get(index)`), nếu lỗi thì thử sang peer khác.
   - Ghi mảnh hợp lệ đúng vị trí `(long) index * 64 KB` vào `.part` bằng `RandomAccessFile` (đồng bộ đoạn `seek + write`).
   - Hỗ trợ Pause/Resume/Stop trên RAM (`paused`, `cancelled`, `pauseLock`, đóng các `Socket` đang mở khi `stop()`).
   - Khi xong toàn bộ mảnh, gọi hàm dùng chung `FileReceiver.finalizeReceivedFile` để kiểm tra SHA-1 toàn file bằng `HashUtils.verifyFileIntegrity`, giải nén nếu là thư mục (`ZipUtils.unzip`), và chuyển ra tên đích an toàn không ghi đè file cũ.

### 4.3. Điều chỉnh ở `AppController` và bộ kiểm thử
- **`AppController.java`**:
  - Bỏ phụ thuộc `TransferControl` và `TransferProtocol`; biến `downloadPreparation` chuyển thành lớp điều khiển hủy gọn (cờ `volatile boolean cancelled` + danh sách `Socket` đang mở để `PeerClient.search` đóng ngay khi hủy tìm nguồn).
  - Các callback UI (`beginTransfer`, `showTransfer`, `setTransferPaused`, `completeTransfer`, `failTransfer`, `clearTransfer`) giữ nguyên hợp đồng với `MainFrameUI`.
- **Bộ kiểm thử (`src/test/java`)**:
  - `DiscoveryAndValidationTest`: giữ nguyên.
  - `GuiRegressionTest`: cập nhật phần kiểm tra giao thức `"SEARCH"` nếu đổi hằng giao thức (từ `TransferProtocol.VERSION` sang hằng mới trong `FileReceiver` / `PeerClient`).
  - `TransferIntegrationTest`: viết lại gọn cho khớp thiết kế mới (giữ kiểm thử gửi file rỗng/nhị phân, từ chối mảnh lỗi SHA-1, từ chối sai SHA-1 toàn file, resume từ `offset` sau khi ngắt kết nối/khởi động lại server, giữ file cũ bằng `(1)`, pause/resume trong giới hạn timeout, hủy nhận không đóng server, gửi/giải nén thư mục, tìm kiếm + tải đa nguồn + chuyển nguồn khi peer lỗi/offline, nhắn tin, và lỗi kết nối). Loại bỏ các ca đặc thù của thiết kế cũ (`BitSet` resume rời rạc ở đa nguồn và giữ kết nối pause dài hơn timeout bằng heartbeat).

---

## 5. Các quyết định kỹ thuật đã chốt và phần để lại cho bước lập kế hoạch

### Các điểm đã tự chốt theo hướng đơn giản (bạn có thể chỉnh nếu muốn)
- **Định danh giao thức & timeout:** dùng `CONNECT_TIMEOUT = 5_000` ms, `READ_TIMEOUT = 30_000` ms, và tăng lên `120_000` ms khi máy gửi chờ máy nhận kiểm tra SHA-1 toàn file / giải nén (thay cho luồng heartbeat nền).
- **Tài nguyên dùng chung:** dùng chung một hàm `finalizeReceivedFile(...)` cho cả `FileReceiver` (`PUSH`) và `MultiSourceDownloader` (`CHUNK`) để kiểm tra SHA-1 toàn file, giữ file cũ bằng tên `(1), (2)...` và giải nén thư mục bằng `ZipUtils.unzip`.
- **Thử kết nối lại khi rớt mạng ở `FileSender`:** chờ hết trạng thái tạm dừng (nếu đang pause) trước khi thử kết nối lại tối đa **3 lần**.

### Phần để lại cho bước lập kế hoạch chi tiết
- Chốt tên hằng phiên bản giao thức (ví dụ giữ `"P2P/2"` hoặc đổi sang `"P2P/SIMPLE"`).
- Định dạng chi tiết file `.offset` trong `.p2p-partials` (`DataOutputStream` ghi `fileName`, `size`, `sha1`, `folderName`, `offset`).
- Thứ tự từng bước viết lại các file, cập nhật `AppController`, cập nhật các bài test và chạy `mvn clean test` để nghiệm thu.
