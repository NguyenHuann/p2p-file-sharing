# Đối chiếu sau triển khai — Nhóm 8

Nguồn yêu cầu: “Bảng phân công Nhóm 8.docx”. Bảng này mô tả phần đã có trong mã nguồn và bằng chứng kiểm thử tự động; nghiệm thu LAN vật lý được ghi riêng bên dưới.

| Phân công | Phần đã hoàn thiện | Bằng chứng kiểm thử |
|---|---|---|
| Ngân: GUI và lắp ráp logic | Giữ form NetBeans, chọn/kéo thả, peer theo IP/cổng, tiến độ và nhật ký từ backend thật. Mọi cập nhật UI được chuyển về EDT; chuẩn bị/nén/băm/tìm nguồn chạy nền. | `GuiRegressionTest`: chọn file không tự gửi; 100% chưa được ghi thành công; lịch sử chỉ ghi một lần; peer trùng tên; tải kết quả thật; cài đặt áp dụng vào dịch vụ TCP. |
| Quân: UDP discovery | Broadcast mỗi 3 giây qua các card LAN; xử lý thông điệp PEER; dùng IP nguồn; bỏ qua chính máy; timeout 15 giây và cập nhật danh sách. | `DiscoveryAndValidationTest`: hai peer trùng tên khác cổng, thông điệp sai, IP nguồn, timeout và đổi định danh. |
| Huân: TCP/chunk/hash/resume | Mảnh 64 KB có SHA-1 riêng và SHA-1 toàn file; RandomAccessFile; lưu bitmap các mảnh đã xác minh; kiểm tra lại khi tiếp tục; kết nối lại; tạm dừng có heartbeat; hủy phiên không đóng server. | `TransferIntegrationTest`: dữ liệu nhị phân/rỗng, hash mảnh/toàn file sai, hash rỗng, file dở dang bị sửa, phục hồi qua khởi động lại, reset kết nối, pause dài hơn timeout, hủy rồi nhận tiếp. |
| Hoàng: đa nguồn/đa luồng | TCP phục vụ song song; tối đa bốn worker tải các mảnh khác nhau từ các peer cùng nội dung; kiểm tra mảnh trước khi ráp; nguồn lỗi được thay thế. | Tải từ hai peer TCP thật; đo nhiều kết nối đồng thời; nguồn hỏng và offline; tiếp tục bitmap rời rạc; pause/hủy/tải lại. |
| Hoàng: gửi thư mục | Nén vào cache riêng; giữ cây thư mục, file ẩn và thư mục rỗng; metadata phân biệt ZIP thường với thư mục; tự giải nén sau xác minh. | Nhận thư mục nhiều tầng, file tiếng Việt và file ẩn; không ghi đè ZIP có sẵn cạnh nguồn; chặn ZIP traversal. |
| Hoàng: ngoại lệ | Lỗi kết nối, lỗi dữ liệu và lỗi ghi được đưa về callback/UI; giữ file cũ và tiến độ đã xác minh. | Kết nối bị từ chối, reset kết nối, hash lỗi, tải đa nguồn có nguồn lỗi và cấu hình cổng bị chiếm. |

Các phần mở rộng trên GUI cũng đã nối thật: tìm file theo catalog, tải từ kết quả, tin nhắn TCP, làm mới peer và lưu/áp dụng tên máy/cổng/thư mục nhận.

## Cách kiểm chứng

Chạy `mvn clean verify`. Maven biên dịch với `release 21`, chạy JUnit và đóng gói JAR có entry point. Xem chi tiết trong `target/surefire-reports/`. Kiểm thử Swing được bỏ qua khi môi trường không có màn hình; cần kiểm tra cột Skipped trong báo cáo.

Kết quả thực hiện ngày **04/12/2026** trên Windows, JDK 25.0.4, Maven 3.9.9, biên dịch đích Java 21:

- `mvn clean verify`: **BUILD SUCCESS**, 29 kiểm thử, 0 lỗi, 0 thất bại, 0 bỏ qua.
- Discovery/validation: 5 ca; GUI: 6 ca; truyền tải tích hợp: 18 ca.
- Khởi chạy JAR bằng `java -jar`: mở cửa sổ Swing, trả lời yêu cầu TCP SEARCH thật và thoát sạch khi đóng cửa sổ.
- `git diff --check`: đạt.
- JAR: `target/p2p-file-sharing-1.0-SNAPSHOT.jar`.

Chưa chạy bằng JVM Java 21 riêng; khả năng tương thích ngôn ngữ/API được kiểm tra qua `--release 21`.

## Nghiệm thu thực tế còn cần nhóm thực hiện

- Ba máy cùng LAN, hai máy chia sẻ cùng file và một máy tải đa nguồn.
- Rút cáp/tắt Wi-Fi một nguồn trong lúc tải, rồi khôi phục mạng; kiểm tra dữ liệu sau khi tải tiếp.
- Kiểm tra Windows Firewall và máy có nhiều card mạng/VPN trong mạng của nhóm.
- Chạy với file lớn theo dung lượng nhóm dùng để trình bày; kiểm tra tốc độ và bộ nhớ trên máy thật.

Các máy cần dùng cùng bản giao thức **P2P/2**. Kiểm thử tích hợp cục bộ không thay thế các bước nghiệm thu LAN vật lý trên.
