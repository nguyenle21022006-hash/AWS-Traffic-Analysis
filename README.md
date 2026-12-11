# Open Traffic Data Analysis with Spark on EMR and Athena

Đồ án môn Điện toán đám mây sử dụng dữ liệu chuyến đi của taxi vàng tại New York để phân tích số chuyến theo thời gian và khu vực. Quy trình dự kiến gồm lưu dữ liệu trên Amazon S3, làm sạch và tổng hợp bằng Apache Spark trên Amazon EMR, rồi truy vấn kết quả bằng Amazon Athena.

## Mục tiêu và phạm vi

- Chuẩn bị và kiểm kê 18 tệp chuyến đi từ tháng 01/2019 đến tháng 06/2020 cùng một bảng tra cứu vùng taxi.
- Xây dựng quy trình Spark để kiểm tra chất lượng, chuẩn hóa và liên kết dữ liệu chuyến đi với bảng tra cứu vùng đón và trả khách.
- Dùng SQL trên Athena để thống kê số chuyến theo khung giờ, theo tháng và theo vùng. Phạm vi phân tích là các chuyến taxi vàng có trong bộ dữ liệu.

## Dịch vụ AWS dự kiến sử dụng

- **Amazon S3** lưu dữ liệu gốc, bảng tra cứu và dữ liệu đã xử lý. [Tài liệu Amazon S3](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Welcome.html)
- **Amazon EMR** chạy Apache Spark để đọc, kiểm tra, làm sạch và tổng hợp dữ liệu. [Tài liệu Spark trên Amazon EMR](https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-spark.html)
- **Amazon Athena** dùng SQL để truy vấn dữ liệu đã xử lý trên S3. [Tài liệu Amazon Athena](https://docs.aws.amazon.com/athena/latest/ug/what-is.html)

## Nguồn và thông tin bộ dữ liệu

Nguồn tải được ghi trong manifest là bộ **Newyork Yellow Taxi Trip Data 2020–2019** do `microize` đăng trên Kaggle. [Trang bộ dữ liệu trên Kaggle](https://www.kaggle.com/datasets/microize/newyork-yellow-taxi-trip-data-2020-2019)

- **Dữ liệu chuyến đi** gồm 18 tệp CSV theo tháng trong `data/raw/`, từ `yellow_tripdata_2019-01.csv` đến `yellow_tripdata_2020-06.csv`. Các tệp ghi thời điểm đón và trả khách, mã vùng, số hành khách, quãng đường, hình thức thanh toán và các khoản tiền.
- **Bảng tra cứu vùng** nằm tại `data/lookup/taxi_zone_lookup.csv` và có bốn cột `LocationID`, `Borough`, `Zone` và `service_zone`. Dự kiến dùng `LocationID` để tra cứu `PULocationID` và `DOLocationID`.

### Dung lượng thực tế từ manifest

Các số liệu dưới đây được tính từ cột `size_bytes` của [manifest.csv](manifest.csv). Một GB bằng 10⁹ byte, một GiB bằng 2³⁰ byte. Giá trị GiB được làm tròn đến chín chữ số thập phân.

| Nhóm dữ liệu | Số tệp | Dung lượng (byte) | GB | GiB |
| --- | ---: | ---: | ---: | ---: |
| Chuyến đi taxi | 18 | 9.358.913.432 | 9,358913432 | 8,716167353 |
| Bảng tra cứu vùng | 1 | 12.322 | 0,000012322 | 0,000011476 |
| **Tổng cộng** | **19** | **9.358.925.754** | **9,358925754** | **8,716178829** |

Riêng các tệp chuyến đi đã đạt ngưỡng tối thiểu 5.000.000.000 byte. Manifest ghi đường dẫn cục bộ và khóa S3 dự kiến với tiền tố `raw/` hoặc `lookup/`. Hai cột `year` và `month` để trống ở dòng bảng tra cứu.

## Kết quả khảo sát tuần 1

Chương trình `explore_dataset.py` đã kiểm tra tiêu đề của cả 18 tệp chuyến đi. Các tệp đều có cùng 18 cột, trùng tên và thứ tự. Chương trình dùng 10.000 dòng đầu của `yellow_tripdata_2019-01.csv` để thống kê.

| Nội dung | Kết quả trên mẫu 10.000 dòng |
| --- | --- |
| Kích thước | 10.000 dòng, 18 cột |
| Giá trị thiếu | `congestion_surcharge` thiếu 10.000 giá trị. 17 cột còn lại có 0 giá trị thiếu. |
| Dòng trùng hoàn toàn | 0 dòng lặp sau lần xuất hiện đầu tiên |
| Kiểu dữ liệu | Pandas đọc hai cột thời điểm và `store_and_fwd_flag` dưới dạng chuỗi. Các cột còn lại có kiểu số. |
| Thống kê mô tả | `trip_distance` trung bình khoảng 2,84 và trung vị 1,90. `total_amount` trung bình khoảng 15,68 và trung vị 12,80. |
| Dấu hiệu cần kiểm tra | Trong 5 dòng đầu có chuyến mang thời điểm đón thuộc năm 2018 dù tên tệp ghi tháng 01/2019. |

Số liệu về giá trị thiếu, dòng trùng và phân bố chỉ mô tả mẫu tháng 01/2019. Kết quả đối chiếu tên và thứ tự cột áp dụng cho cả 18 tệp chuyến đi.

## Phương án làm sạch dữ liệu dự kiến

1. Khai báo kiểu dữ liệu khi đọc bằng Spark. Chuyển thời điểm đón và trả khách sang kiểu thời gian. Giữ mã vùng và mã nghiệp vụ ở kiểu phù hợp để tra cứu.
2. Thống kê giá trị thiếu theo tháng. Đối chiếu ý nghĩa của `congestion_surcharge` trước khi quyết định giữ giá trị thiếu hay xử lý theo quy tắc nghiệp vụ.
3. Kiểm tra bản ghi trùng, thời điểm trả trước thời điểm đón, thời điểm đón ngoài tháng của tệp, quãng đường bằng 0 hoặc âm và số tiền bất thường. Ghi số dòng theo từng loại và xác định cách xử lý sau khi kiểm tra ngữ cảnh.
4. Đối chiếu mã vùng đón và trả khách với bảng tra cứu. Thống kê các mã thiếu hoặc không tìm thấy trước khi tổng hợp theo khu vực.
5. Giữ dữ liệu gốc và ghi kết quả xử lý riêng dưới dạng Parquet, dự kiến phân vùng theo năm và tháng của thời điểm đón để phục vụ truy vấn Athena.

## Cấu trúc thư mục

| Thư mục | Chức năng |
| --- | --- |
| `data/` | Chứa dữ liệu đầu vào trên máy. |
| `data/raw/` | Lưu 18 tệp CSV chuyến đi gốc. |
| `data/lookup/` | Lưu bảng tra cứu vùng taxi. |
| `scripts/` | Chứa chương trình khảo sát và tạo manifest. Các chương trình Spark sẽ bổ sung ở giai đoạn xử lý. |
| `sql/` | Dành cho câu lệnh tạo bảng và truy vấn phân tích trên Athena. |
| `architecture/` | Dành cho sơ đồ kiến trúc và mô tả luồng dữ liệu. |
| `infrastructure/` | Dành cho cấu hình và tài liệu về hạ tầng AWS. |
| `charts/` | Lưu biểu đồ trực quan hóa kết quả phân tích. |
| `evidence/` | Tập hợp minh chứng thực hiện đồ án theo tuần. |
| `evidence/week1/` đến `evidence/week4/` | Lưu minh chứng của từng tuần tương ứng. |
| `reports/` | Lưu báo cáo tiến độ và báo cáo tổng kết. |

Ở thư mục gốc, `README.md` giới thiệu dự án, `manifest.csv` kiểm kê dữ liệu và `.gitignore` quy định các tệp và thư mục Git bỏ qua, bao gồm `data/raw/` và `data/lookup/`.

## Hướng dẫn tải dữ liệu

1. Mở trang bộ dữ liệu, đăng nhập nếu được yêu cầu và chọn **Download**. [Trang tải dữ liệu trên Kaggle](https://www.kaggle.com/datasets/microize/newyork-yellow-taxi-trip-data-2020-2019)
2. Giải nén và đặt trực tiếp 18 tệp `yellow_tripdata_YYYY-MM.csv` của giai đoạn 01/2019–06/2020 vào `data/raw/`.
3. Đặt bảng tra cứu tại `data/lookup/taxi_zone_lookup.csv`. Nếu tệp tải xuống có tên khác, dùng `taxi_zone_lookup.csv` làm tên tệp trong thư mục dự án.

## Chạy chương trình tuần 1

Mở Terminal tại thư mục gốc dự án. Cần Python 3 và thư viện Pandas để chạy chương trình khảo sát. Cài Pandas vào môi trường Python đang dùng nếu chưa có.

```sh
python -m pip install pandas
python scripts/explore_dataset.py
python scripts/create_manifest.py
```

- `explore_dataset.py` kiểm tra cấu trúc cột của các tệp chuyến đi và đọc tối đa 10.000 dòng từ tệp chuyến đi đầu tiên theo tên. Terminal in 5 dòng đầu, kiểu dữ liệu, số giá trị thiếu, số dòng trùng và thống kê mô tả.
- `create_manifest.py` dùng thư viện chuẩn của Python để kiểm tra đủ 18 tệp chuyến đi và một bảng tra cứu, lấy dung lượng từ hệ thống tệp và ghi `manifest.csv` ở thư mục gốc. Terminal in số tệp, dung lượng dữ liệu taxi và kết quả kiểm tra ngưỡng tối thiểu.

## Kế hoạch thực hiện trong 4 tuần

| Tuần | Công việc dự kiến |
| --- | --- |
| 1 | Chuẩn bị cấu trúc dự án, tải dữ liệu gốc, khảo sát dữ liệu và tạo manifest. |
| 2 | Hoàn thiện sơ đồ kiến trúc, chuẩn bị hạ tầng S3 và EMR, xây dựng quy trình Spark để kiểm tra và làm sạch dữ liệu. |
| 3 | Chạy quy trình xử lý, lưu kết quả dạng Parquet, tạo bảng và viết truy vấn phân tích trên Athena. |
| 4 | Đối chiếu kết quả truy vấn, trực quan hóa, tổng hợp minh chứng và hoàn thiện báo cáo. |

## Tiến độ hiện tại

Thành viên 2 đã chuẩn bị cấu trúc thư mục và `.gitignore`, kiểm tra đủ 19 tệp dữ liệu trên máy, chạy khảo sát mẫu và tạo manifest. Công việc đã kiểm chứng hiện nằm ở tuần 1. Sơ đồ kiến trúc, triển khai AWS, xử lý bằng Spark và truy vấn Athena thuộc kế hoạch các tuần tiếp theo. Các khóa S3 trong manifest mới là đường dẫn dự kiến.
