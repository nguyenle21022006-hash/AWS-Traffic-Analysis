# Open Traffic Data Analysis with Spark on EMR and Athena

Đồ án môn Điện toán đám mây phân tích dữ liệu giao thông mở. Dự án dự kiến dùng Apache Spark trên Amazon EMR để làm sạch, biến đổi và tổng hợp dữ liệu, sau đó dùng Amazon Athena để truy vấn kết quả lưu trên Amazon S3.

## Mục tiêu

- Chuẩn bị dữ liệu giao thông mở và dữ liệu tra cứu phục vụ phân tích.
- Xây dựng quy trình xử lý bằng Spark và viết truy vấn Athena để phân tích lưu lượng giao thông theo thời gian và khu vực.

## Cấu trúc thư mục

| Thư mục | Chức năng |
| --- | --- |
| `data/` | Chứa dữ liệu đầu vào trên máy. |
| `data/raw/` | Lưu dữ liệu giao thông gốc khi có bộ dữ liệu thực tế. |
| `data/lookup/` | Lưu dữ liệu tra cứu, chẳng hạn bảng mã khu vực hoặc trạm đo. |
| `scripts/` | Dành cho các tập lệnh xử lý và phân tích dữ liệu bằng Spark. |
| `sql/` | Dành cho câu lệnh tạo bảng và truy vấn phân tích trên Athena. |
| `architecture/` | Lưu sơ đồ kiến trúc và mô tả luồng dữ liệu. |
| `infrastructure/` | Dành cho cấu hình và tài liệu về hạ tầng AWS. |
| `charts/` | Lưu biểu đồ trực quan hóa kết quả phân tích. |
| `evidence/` | Tập hợp minh chứng thực hiện đồ án theo tuần. |
| `evidence/week1/` | Lưu minh chứng công việc tuần 1. |
| `evidence/week2/` | Lưu minh chứng công việc tuần 2. |
| `evidence/week3/` | Lưu minh chứng công việc tuần 3. |
| `evidence/week4/` | Lưu minh chứng công việc tuần 4. |
| `reports/` | Lưu báo cáo tiến độ và báo cáo tổng kết. |

## Tuần 1

Thành viên 2 chuẩn bị cấu trúc thư mục và thiết lập quy tắc bỏ qua tệp cho Git.
