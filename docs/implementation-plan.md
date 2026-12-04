# Hoàn thiện theo bảng phân công Nhóm 8

## Phạm vi và lựa chọn

Giữ Java 21, Swing/NetBeans, UDP khám phá peer và TCP truyền dữ liệu. Thực hiện theo yêu cầu tiếp tục triển khai các phần thiếu đã được đối chiếu với tài liệu phân công. Không thêm dịch vụ trung tâm hoặc thư viện runtime.

Mở rộng giao thức TCP có phiên bản để hỗ trợ gửi file, tìm file được chia sẻ, yêu cầu từng mảnh và tin nhắn. Mọi máy chạy phiên bản mới để cùng sử dụng giao thức này. Hash SHA-1 từng mảnh 64 KB và toàn file dùng để phát hiện lỗi truyền. Máy nhận giữ dữ liệu tạm và trạng thái các mảnh đã xác minh, chỉ công bố file hoàn chỉnh sau khi kiểm tra toàn vẹn. File có sẵn tại đích được giữ an toàn bằng tên thay thế khi khác nội dung.

Các phương án đã cân nhắc: chỉ vá giao thức gửi hiện tại sẽ không đáp ứng tải đa nguồn; thêm máy chủ trung tâm làm thay đổi mô hình LAN P2P. Chọn mở rộng TCP trực tiếp giữa các peer và tái sử dụng cùng metadata cho gửi và tải đa nguồn.

## Thứ tự thực hiện

1. Bỏ tiến trình/dữ liệu mô phỏng; sửa báo thành công, lịch sử, định danh peer và dừng phiên nhận.
2. Thêm metadata, xác minh từng mảnh, lưu trạng thái và tiếp tục tải sau ngắt kết nối.
3. Nén thư mục vào cache riêng; tự giải nén sau khi xác minh, không ghi đè ZIP cạnh thư mục nguồn.
4. Công bố file thật, tìm kiếm qua TCP và tải các mảnh song song từ nhiều peer, chuyển nguồn khi lỗi.
5. Nối tin nhắn, làm mới danh sách, cấu hình tên/cổng/thư mục lưu và lưu cấu hình.
6. Kiểm thử giao thức và hồi quy GUI, build ứng dụng, cập nhật hướng dẫn sử dụng.

## Tiêu chí nghiệm thu

- Chọn file chỉ thêm vào danh sách chia sẻ; không phát sinh lịch sử thành công.
- Không gọi hoàn tất nếu hash sai/rỗng hoặc chưa nhận xác nhận của máy bên kia.
- Kiểm tra từng mảnh và toàn file; chỉ tiếp tục các mảnh đã xác minh của đúng nội dung.
- Dừng nhận một file vẫn nhận được file tiếp theo; pause/resume không mất tiến độ đã lưu.
- Nhận thư mục có cấu trúc lồng nhau và tự giải nén.
- Cùng một file trên nhiều peer được tải bằng nhiều kết nối đồng thời; nguồn lỗi được thay thế.
- Các peer trùng tên vẫn phân biệt theo IP và cổng.
- Tìm kiếm, nhắn tin và cấu hình dùng backend thật.
- Có kiểm thử tự động cho lỗi toàn vẹn, gián đoạn, tải đa nguồn và trạng thái GUI.

Kiểm thử LAN vật lý/rút cáp trên nhiều máy vẫn cần thực hiện trong môi trường nhóm; kiểm thử tích hợp tại đây dùng nhiều peer TCP cục bộ độc lập.
