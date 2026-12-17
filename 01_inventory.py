import pandas as pd

df = pd.read_csv("data/energydata_complete.csv")
sensor_cols = [c for c in df.columns if c not in ["date", "rv1", "rv2"]]

print("=== INVENTARISASI DATASET ===")
print(f"Total baris CSV        : {len(df):,}")
print(f"Total kolom CSV        : {len(df.columns)} (26 kanal sensor dipakai; rv1 & rv2 dikecualikan)")
print(f"Estimasi baris unpivot : {len(df) * len(sensor_cols):,} baris pengukuran")
print(f"Rentang waktu          : {df['date'].min()} s.d. {df['date'].max()}")
print(f"Timestamp duplikat     : {df['date'].duplicated().sum()}")
print(f"Total nilai hilang     : {df[sensor_cols].isna().sum().sum()}")
print("\nDaftar 26 Kanal Sensor:")
print(sensor_cols)
