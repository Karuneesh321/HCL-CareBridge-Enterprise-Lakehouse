
from pathlib import Path
from datetime import timedelta
import random
import pandas as pd
from faker import Faker

fake = Faker("en_IN")
Faker.seed(42)
random.seed(42)

ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "data" / "source"
OUTPUT.mkdir(parents=True, exist_ok=True)

CITIES = ["Bengaluru", "Mumbai", "Chennai", "Hyderabad", "Pune"]

REGIONS = {
    "Bengaluru": "South",
    "Mumbai": "West",
    "Chennai": "South",
    "Hyderabad": "South",
    "Pune": "West"
}

# 1. CLINICS
clinics = []

for i in range(1, 26):
    city = random.choice(CITIES)

    clinics.append({
        "clinic_id": f"CL{i:03d}",
        "clinic_name": f"CareBridge Clinic {i}",
        "city": city,
        "region": REGIONS[city],
        "active_flag": 1
    })

# 2. PATIENTS
patients = []

for i in range(1, 5001):
    registration = fake.date_between(
        start_date="-5y", end_date="-1y"
    )

    patients.append({
        "patient_id": f"PT{i:05d}",
        "full_name": f"Synthetic Patient {i}",
        "date_of_birth": fake.date_between(
            start_date=(registration - pd.DateOffset(years=90)).date(),
            end_date=(registration - pd.DateOffset(years=1)).date()
        ),
        "city": random.choice(CITIES),
        "registration_date": registration,
        "source_system": random.choice(
            ["HMS", "CLINIC_PORTAL", "PARTNER"]
        ),
        "updated_at": fake.date_time_between(
            start_date="-1y", end_date="now"
        )
    })

# 3. APPOINTMENTS
appointments = []

statuses = (
    ["COMPLETED"] * 10000
    + ["CANCELLED"] * 2500
    + ["NO_SHOW"] * 1500
    + ["SCHEDULED"] * 1000
)

random.shuffle(statuses)

for i, status in enumerate(statuses, 1):
    appointment_date = fake.date_time_between(
        start_date="-1y", end_date="-7d"
    )

    appointments.append({
        "appointment_id": f"AP{i:06d}",
        "patient_id": random.choice(patients)["patient_id"],
        "clinic_id": random.choice(clinics)["clinic_id"],
        "appointment_datetime": appointment_date,
        "appointment_status": status,
        "booking_channel": random.choice(
            ["ONLINE", "WALK_IN", "PHONE", "APP"]
        ),
        "updated_at": appointment_date + timedelta(hours=2)
    })

# 4. VISITS
visits = []

completed = [
    a for a in appointments
    if a["appointment_status"] == "COMPLETED"
]

for i, appointment in enumerate(completed, 1):
    visits.append({
        "visit_id": f"VS{i:06d}",
        "appointment_id": appointment["appointment_id"],
        "patient_id": appointment["patient_id"],
        "clinic_id": appointment["clinic_id"],
        "visit_datetime": (
            appointment["appointment_datetime"]
            + timedelta(minutes=random.randint(0, 60))
        ),
        "visit_type": random.choice(
            ["CONSULTATION", "FOLLOW_UP", "DIAGNOSTIC"]
        ),
        "visit_status": "COMPLETED"
    })

# 5. BILLING
billing = []

for i, visit in enumerate(random.sample(visits, 8000), 1):
    gross = random.randint(500, 25000)
    discount = round(
        gross * random.choice([0, 0.05, 0.10, 0.15]), 2
    )
    net = round(gross - discount, 2)

    billing.append({
        "bill_id": f"BL{i:06d}",
        "visit_id": visit["visit_id"],
        "bill_date": visit["visit_datetime"].date(),
        "gross_amount": gross,
        "discount_amount": discount,
        "net_amount": net,
        "bill_status": "ISSUED",
        "updated_at": (
            visit["visit_datetime"] + timedelta(hours=2)
        )
    })

# 6. PAYMENTS
payments = []

for i, bill in enumerate(random.sample(billing, 6000), 1):
    status = random.choices(
        ["SUCCESS", "FAILED", "PENDING"],
        weights=[85, 10, 5]
    )[0]

    amount = round(
        bill["net_amount"] * random.choice([0.5, 1.0]), 2
    )

    payments.append({
        "payment_id": f"PY{i:06d}",
        "bill_id": bill["bill_id"],
        "payment_datetime": (
            bill["updated_at"]
            + timedelta(days=random.randint(0, 5))
        ),
        "payment_amount": amount,
        "payment_status": status,
        "payment_reference": f"REF{i:08d}"
    })

# EXPORT ALL DATASETS
datasets = {
    "patients": patients,
    "appointments": appointments,
    "visits": visits,
    "billing": billing,
    "payments": payments,
    "clinics": clinics
}

total = 0

print("\nCAREBRIDGE DATA GENERATION")
print("-" * 45)

for name, records in datasets.items():
    df = pd.DataFrame(records)
    path = OUTPUT / f"{name}.csv"
    df.to_csv(path, index=False)

    total += len(df)
    print(f"{name}.csv: {len(df):,} records generated")

print("-" * 45)
print(f"Total records: {total:,}")
print(f"Output folder: {OUTPUT}")
print("Data generation completed successfully!")
