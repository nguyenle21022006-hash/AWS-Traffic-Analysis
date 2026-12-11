
import pandas as pd
from pathlib import Path

# 1. Lay danh sach file du lieu taxi
files = sorted(Path("data/raw").rglob("yellow_tripdata_*.csv"))

if not files:
    raise FileNotFoundError("Khong tim thay du lieu taxi")

print("So file CSV:", len(files))

# 2. Kiem tra cau truc cot
reference_columns = pd.read_csv(files[0], nrows=0).columns.tolist()

print("\nKIEM TRA CAU TRUC COT")

for file in files:
    columns = pd.read_csv(file, nrows=0).columns.tolist()

    print(file.name, "| So cot:", len(columns),
          "| Giong nhau:", columns == reference_columns)

# 3. Doc 10.000 dong dau tien cua file dau tien
df = pd.read_csv(files[0], nrows=10000)

print("\nFile khao sat:", files[0].name)

# 4. Kich thuoc du lieu mau
print("\n=== KICH THUOC")
print(df.shape)

# 5. Hien thi 5 dong dau tien
print("\nDU LIEU MAU")
print(df.head().to_string(index=False))

# 6. Kieu du lieu
print("\nKIEU DU LIEU")
print(df.dtypes)

# 7. Du lieu bi thieu
print("\nMISSING VALUES")
print(df.isnull().sum())

# 8. Du lieu trung lap
print("\nDUPLICATES")
print(df.duplicated().sum())

# 9. Thong ke mo ta
print("\nDESCRIPTIVE STATISTICS")
print(df.describe().T)
