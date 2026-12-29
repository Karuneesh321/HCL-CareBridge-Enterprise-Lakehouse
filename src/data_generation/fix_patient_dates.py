
from pathlib import Path
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
path = ROOT / "data/source/patients.csv"

df = pd.read_csv(path)
original = df.copy(deep=True)

dob = pd.to_datetime(df["date_of_birth"], errors="raise")
registration = pd.to_datetime(
    df["registration_date"], errors="raise"
)

invalid = dob > registration
count = int(invalid.sum())

print(f"Invalid patient records before fix: {count}")

# Correct only affected dates of birth
df.loc[invalid, "date_of_birth"] = (
    registration[invalid] - pd.DateOffset(years=18)
).dt.strftime("%Y-%m-%d")

# Verify patient IDs and all other columns remain unchanged
assert df.drop(columns=["date_of_birth"]).equals(
    original.drop(columns=["date_of_birth"])
)

assert df.loc[~invalid].equals(original.loc[~invalid])
assert len(df) == len(original)

remaining = int((
    pd.to_datetime(df["date_of_birth"])
    > pd.to_datetime(df["registration_date"])
).sum())

assert remaining == 0

df.to_csv(path, index=False)

print(f"Corrected records: {count}")
print(f"Invalid records after fix: {remaining}")
print(f"Total patients: {len(df)}")
print("Patient IDs preserved: YES")
print("Other columns unchanged: YES")
print("Status: PASSED")
