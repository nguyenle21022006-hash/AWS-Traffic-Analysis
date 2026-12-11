"""Tạo danh mục tệp dữ liệu NYC Taxi cho tuần 1."""

import csv
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
LOOKUP_FILE = PROJECT_ROOT / "data" / "lookup" / "taxi_zone_lookup.csv"
MANIFEST_FILE = PROJECT_ROOT / "manifest.csv"
SOURCE_URL = "https://www.kaggle.com/datasets/microize/newyork-yellow-taxi-trip-data-2020-2019"
BYTES_PER_GB = 10**9
BYTES_PER_GIB = 2**30
MIN_TAXI_BYTES = 5_000_000_000
COLUMNS = (
    "file_name", "data_type", "year", "month", "format", "size_bytes",
    "size_gb", "source_url", "local_path", "s3_key",
)


def manifest_row(path, data_type):
    year, month = "", ""
    if data_type == "raw":
        year, month = path.stem.rsplit("_", 1)[1].split("-")

    # Lấy kích thước từ hệ thống tệp mà không mở nội dung CSV.
    size_bytes = path.stat().st_size
    return {
        "file_name": path.name,
        "data_type": data_type,
        "year": year,
        "month": month,
        "format": "CSV",
        "size_bytes": size_bytes,
        "size_gb": f"{size_bytes / BYTES_PER_GB:.9f}",
        "source_url": SOURCE_URL,
        "local_path": path.relative_to(PROJECT_ROOT).as_posix(),
        "s3_key": f"{data_type}/{path.name}",  # Khóa S3 dự kiến.
    }


def main():
    # Kiểm tra đúng tập tệp từ tháng 01/2019 đến hết tháng 06/2020.
    expected_names = {
        f"yellow_tripdata_{year}-{month:02d}.csv"
        for year, last_month in ((2019, 12), (2020, 6))
        for month in range(1, last_month + 1)
    }
    taxi_files = sorted(path for path in RAW_DIR.glob("yellow_tripdata_*.csv") if path.is_file())
    actual_names = {path.name for path in taxi_files}
    if actual_names != expected_names:
        missing = ", ".join(sorted(expected_names - actual_names)) or "không có"
        extra = ", ".join(sorted(actual_names - expected_names)) or "không có"
        raise SystemExit(f"Danh sách tệp taxi không đúng. Tệp thiếu: {missing}. Tệp ngoài phạm vi: {extra}.")
    if not LOOKUP_FILE.is_file():
        raise SystemExit(f"Không tìm thấy tệp Lookup: {LOOKUP_FILE}")

    taxi_rows = [manifest_row(path, "raw") for path in taxi_files]
    lookup_rows = [manifest_row(LOOKUP_FILE, "lookup")]
    rows = taxi_rows + lookup_rows

    # Chỉ thay manifest sau khi đã ghi đầy đủ các dòng.
    temp_file = MANIFEST_FILE.with_suffix(".csv.tmp")
    output = temp_file.open("x", encoding="utf-8", newline="")
    try:
        with output:
            writer = csv.DictWriter(output, fieldnames=COLUMNS)
            writer.writeheader()
            writer.writerows(rows)
        temp_file.replace(MANIFEST_FILE)
    except BaseException:
        temp_file.unlink(missing_ok=True)
        raise

    total_taxi_bytes = sum(row["size_bytes"] for row in taxi_rows)
    meets_minimum = "Đạt" if total_taxi_bytes >= MIN_TAXI_BYTES else "Chưa đạt"
    print(f"Tệp đã tạo: {MANIFEST_FILE}")
    print(f"Số tệp taxi: {len(taxi_rows)}")
    print(f"Số tệp Lookup: {len(lookup_rows)}")
    print(f"Tổng số tệp: {len(rows)}")
    print(f"Tổng dung lượng taxi: {total_taxi_bytes} bytes")
    print(f"Tổng dung lượng taxi theo GB: {total_taxi_bytes / BYTES_PER_GB:.9f} GB")
    print(f"Tổng dung lượng taxi theo GiB: {total_taxi_bytes / BYTES_PER_GIB:.9f} GiB")
    print(f"Ngưỡng tối thiểu {MIN_TAXI_BYTES} bytes: {meets_minimum}")


if __name__ == "__main__":
    main()
