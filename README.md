# P2P File Sharing — Nhóm 8

Ứng dụng Java Swing chia sẻ file/thư mục trong mạng LAN, tự tìm các máy bằng UDP và truyền dữ liệu qua TCP. Không cần máy chủ trung tâm.

## Chạy ứng dụng

Cần **JDK 21 trở lên** và **Maven 3.9 trở lên** (hoặc Maven tích hợp trong NetBeans).

```powershell
mvn clean verify
java -jar target/p2p-file-sharing-1.0-SNAPSHOT.jar
```

Có thể đặt tên máy, cổng TCP và cổng UDP khi chạy:

```powershell
java -jar target/p2p-file-sharing-1.0-SNAPSHOT.jar "May-Huan" 9000 8888
```

Các máy dùng cùng cổng UDP (mặc định **8888**) và kết nối cùng LAN. Cổng TCP mặc định **9000**. Cho phép Java nhận kết nối trên mạng riêng trong Windows Firewall để các máy phát hiện và truyền file cho nhau.

## Sử dụng

1. Mở ứng dụng trên các máy. Danh sách peer tự cập nhật; máy không phát tín hiệu trong 15 giây sẽ được loại bỏ. Các máy trùng tên vẫn phân biệt theo IP và cổng.
2. **Chia sẻ file / File của tôi:** chọn hoặc kéo thả file/thư mục. Nếu chọn từ Trang chủ, ứng dụng tự chuyển sang Chia sẻ file để bạn chọn máy đích và bấm Gửi. Các mục này được chuẩn bị trên luồng nền và công bố để máy khác tìm. Việc chọn file không tự gửi và không tạo lịch sử thành công.
3. **Gửi:** chọn máy nhận trong trang Chia sẻ file và bấm Gửi. Các mục trong cùng lượt được gửi lần lượt.
4. **Tìm kiếm file:** nhập từ khóa và bấm Tìm kiếm. Kết quả đến từ các máy đang chia sẻ thật. Chọn một kết quả và bấm Tải file đã chọn. Ứng dụng tìm các peer có cùng nội dung và dùng tối đa bốn worker tải các mảnh song song; nguồn lỗi được thay bằng nguồn khác.
5. **Tạm dừng / tiếp tục:** nút `Ⅱ / ▶` ở ô truyền tải. Nút `×` dừng lượt truyền và giữ các mảnh đã xác minh. Dừng nhận một file không đóng dịch vụ nhận các file tiếp theo.
6. **Tin nhắn:** chọn đúng máy theo tên/IP/cổng và gửi. Tin nhắn được ghi vào cuộc trò chuyện sau khi phía nhận xác nhận.
7. **Cài đặt:** đổi tên, cổng TCP hoặc thư mục lưu, rồi bấm Lưu cài đặt. Cấu hình chỉ được áp dụng/lưu khi hợp lệ và mở được cổng mới; hoàn tất hoặc dừng truyền tải trước khi đổi.

Thư mục nhận mặc định là `~/P2PShare`. Cấu hình được lưu ở `~/.p2p-share/settings.properties` và được đọc ở lần chạy sau. Có thể dùng cấu hình riêng để chạy nhiều ứng dụng trên cùng máy:

```powershell
java -Dp2p.config=peer-a.properties -jar target/p2p-file-sharing-1.0-SNAPSHOT.jar "Peer A" 9001 8888
java -Dp2p.config=peer-b.properties -jar target/p2p-file-sharing-1.0-SNAPSHOT.jar "Peer B" 9002 8888
```

## Toàn vẹn, tiếp tục tải và thư mục

- Chia file thành mảnh **64 KB**, kèm SHA-1 cho từng mảnh và toàn file. SHA-1 ở đây phục vụ phát hiện lỗi dữ liệu truyền.
- Chỉ ghi nhận thành công sau khi nhận đủ mảnh và xác minh toàn file; phía gửi phải nhận được xác nhận hoàn tất.
- Dữ liệu dở dang được lưu trong `.p2p-partials` dưới thư mục nhận, kèm trạng thái các mảnh đã xác minh. Khi ứng dụng khởi động lại, gửi/tải lại đúng file sẽ tiếp tục phần còn thiếu. Các mảnh được kiểm tra lại trước khi tái sử dụng.
- Gửi trực tiếp tự kết nối lại tối đa bốn lần khi lỗi mạng tạm thời. Khi các lần thử hết hoặc mọi nguồn tải đều lỗi, khôi phục mạng rồi gửi/tải lại để tiếp tục.
- Thư mục được nén trong cache riêng của phiên chạy, truyền có đánh dấu thư mục và tự giải nén sau khi xác minh. Giữ cả thư mục con rỗng và file ẩn. Liên kết tượng trưng không được nén.
- File có sẵn với nội dung khác được giữ nguyên: bản nhận dùng hậu tố `(1)`, `(2)`, …; thư mục có sẵn cũng được giữ bằng tên mới.
- Một ứng dụng có thể gửi và nhận đồng thời; mỗi chiều có một lượt đang hoạt động. Dịch vụ TCP vẫn phục vụ nhiều yêu cầu mảnh, tìm kiếm và tin nhắn song song.

Giao thức TCP hiện tại là **P2P/2**. Các máy cần chạy cùng phiên bản mới để trao đổi được với nhau.

## Kiểm thử

```powershell
mvn test
```

Các kiểm thử dùng thư mục tạm và các peer TCP cục bộ độc lập, bao phủ truyền file rỗng/nhị phân, hash sai/rỗng, phục hồi sau gián đoạn/khởi động lại, giữ file cũ, pause/resume, hủy nhận rồi nhận tiếp, tự giải nén, tìm kiếm/tin nhắn thật, tải song song và chuyển nguồn khi lỗi, UDP timeout và hồi quy giao diện.

Kiểm thử Swing cần môi trường có màn hình; khi chạy headless, nhóm kiểm thử GUI sẽ được bỏ qua. Báo cáo nằm trong `target/surefire-reports/`.

Nghiệm thu trên LAN thực tế: chạy ít nhất ba máy; hai máy cùng chia sẻ một file lớn, máy thứ ba tìm và tải; thử tạm dừng, ngắt một nguồn, nối lại mạng và khởi động lại ứng dụng. Kiểm tra thư mục nhiều tầng, file rỗng, tên tiếng Việt và việc nhận file tiếp theo sau khi hủy.

## Cấu trúc chính

```text
src/main/java/com/mycompany/p2pfilesharing/
├── P2pFileSharing.java          # Khởi chạy Swing trên EDT
├── AppController.java          # Nối giao diện, discovery, truyền tải và cấu hình
├── gui/                        # Giao diện NetBeans và sự kiện
├── model/                      # Peer, FileManifest, SharedFile, AppSettings
├── network/
│   ├── udp/                    # Broadcast định kỳ, danh sách peer và timeout
│   └── tcp/                    # Gửi/nhận, catalog, tải đa nguồn, dữ liệu tạm
└── utils/                      # Hash và ZIP
src/test/java/                  # Kiểm thử tích hợp và hồi quy Swing
```

Đối chiếu phạm vi triển khai: [kế hoạch](docs/implementation-plan.md) và [bảng hoàn thành/bằng chứng kiểm thử](docs/completion-checklist.md).
