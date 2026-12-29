
from pathlib import Path
from datetime import timedelta
import pandas as pd

ROOT = Path(__file__).resolve().parents[2]
SOURCE = ROOT / "data" / "source"
INCREMENTAL = ROOT / "data" / "incremental"

INCREMENTAL.mkdir(parents=True, exist_ok=True)

patients = pd.read_csv(SOURCE / "patients.csv")
appointments = pd.read_csv(SOURCE / "appointments.csv")
billing = pd.read_csv(SOURCE / "billing.csv")

# Generate timestamp newer than existing records
latest = max(
    pd.to_datetime(patients["updated_at"]).max(),
    pd.to_datetime(appointments["updated_at"]).max(),
    pd.to_datetime(billing["updated_at"]).max()
)

timestamp = latest + timedelta(days=1)
timestamp_str = timestamp.strftime("%Y-%m-%d %H:%M:%S")

# 1. Insert 10 new patients
new_patients = []

for i in range(5001, 5011):
    new_patients.append({
        "patient_id": f"PT{i:05d}",
        "full_name": f"Synthetic Patient {i}",
        "date_of_birth": "2000-05-15",
        "city": "Bengaluru",
        "registration_date": timestamp.date(),
        "source_system": "HMS",
        "updated_at": timestamp_str
    })

# 2. Update 5 existing patients
patient_updates = patients.head(5).copy()
patient_updates["city"] = "Mysuru"
patient_updates["updated_at"] = timestamp_str

patient_changes = pd.concat(
    [pd.DataFrame(new_patients), patient_updates],
    ignore_index=True
)

# 3. Insert 10 new appointments
new_appointments = []

for i in range(15001, 15011):
    new_appointments.append({
        "appointment_id": f"AP{i:06d}",
        "patient_id": f"PT{5001 + i - 15001:05d}",
        "clinic_id": "CL001",
        "appointment_datetime": timestamp_str,
        "appointment_status": "SCHEDULED",
        "booking_channel": "ONLINE",
        "updated_at": timestamp_str
    })

# 4. Update 5 scheduled appointments
appointment_updates = appointments[
    appointments["appointment_status"] == "SCHEDULED"
].head(5).copy()

appointment_updates["appointment_status"] = "CANCELLED"
appointment_updates["updated_at"] = timestamp_str

appointment_changes = pd.concat(
    [pd.DataFrame(new_appointments), appointment_updates],
    ignore_index=True
)

# 5. Correct 5 existing billing records
billing_changes = billing.head(5).copy()

old_revenue = billing_changes["net_amount"].sum()

billing_changes["discount_amount"] = (
    billing_changes["gross_amount"] * 0.20
).round(2)

billing_changes["net_amount"] = (
    billing_changes["gross_amount"]
    - billing_changes["discount_amount"]
).round(2)

billing_changes["updated_at"] = timestamp_str

new_revenue = billing_changes["net_amount"].sum()

# Save incremental datasets separately
patient_changes.to_csv(
    INCREMENTAL / "patients.csv", index=False
)

appointment_changes.to_csv(
    INCREMENTAL / "appointments.csv", index=False
)

billing_changes.to_csv(
    INCREMENTAL / "billing.csv", index=False
)

print("\nCAREBRIDGE INCREMENTAL DATA GENERATION")
print("-" * 50)
print("New patients: 10")
print("Updated patients: 5")
print("New appointments: 10")
print("Updated appointments: 5")
print("Billing corrections: 5")
print("-" * 50)
print("Total incremental records: 35")
print(f"Original billing total: {old_revenue:.2f}")
print(f"Corrected billing total: {new_revenue:.2f}")
print(f"Revenue adjustment: {new_revenue-old_revenue:.2f}")
print(f"Update timestamp: {timestamp_str}")
print("Incremental datasets generated successfully!")
