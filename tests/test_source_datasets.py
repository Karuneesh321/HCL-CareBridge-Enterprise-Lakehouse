
from pathlib import Path
import pandas as pd
import pytest

ROOT = Path(__file__).resolve().parents[1]
SOURCE = ROOT / "data" / "source"

DATASETS = {
    "patients": (5000, "patient_id"),
    "appointments": (15000, "appointment_id"),
    "visits": (10000, "visit_id"),
    "billing": (8000, "bill_id"),
    "payments": (6000, "payment_id"),
    "clinics": (25, "clinic_id")
}

@pytest.fixture(scope="module")
def data():
    return {
        name: pd.read_csv(SOURCE / f"{name}.csv")
        for name in DATASETS
    }

# Validate record counts
@pytest.mark.parametrize("name", DATASETS.keys())
def test_record_count(data, name):
    assert len(data[name]) == DATASETS[name][0]

# Validate primary keys
@pytest.mark.parametrize("name", DATASETS.keys())
def test_primary_keys(data, name):
    key = DATASETS[name][1]
    assert data[name][key].notna().all()
    assert data[name][key].is_unique

# Validate foreign key relationships
@pytest.mark.parametrize("child,parent,key", [
    ("appointments", "patients", "patient_id"),
    ("appointments", "clinics", "clinic_id"),
    ("visits", "appointments", "appointment_id"),
    ("visits", "patients", "patient_id"),
    ("visits", "clinics", "clinic_id"),
    ("billing", "visits", "visit_id"),
    ("payments", "billing", "bill_id")
])
def test_foreign_keys(data, child, parent, key):
    assert data[child][key].notna().all()
    assert data[child][key].isin(data[parent][key]).all()

# Validate billing calculations
def test_billing_calculation(data):
    bills = data["billing"]
    expected = bills["gross_amount"] - bills["discount_amount"]
    assert ((expected - bills["net_amount"]).abs() < 0.01).all()

# Validate financial values
def test_non_negative_billing(data):
    columns = ["gross_amount", "discount_amount", "net_amount"]
    assert (data["billing"][columns] >= 0).all().all()

def test_non_negative_payments(data):
    assert (data["payments"]["payment_amount"] >= 0).all()

# Validate synthetic patient identities
def test_synthetic_patients(data):
    assert data["patients"]["full_name"].str.startswith(
        "Synthetic Patient"
    ).all()

def test_patient_date_chronology():
    from pathlib import Path
    import pandas as pd

    root = Path(__file__).resolve().parents[1]

    for path in [
        root / "data/source/patients.csv",
        root / "data/incremental/patients.csv"
    ]:
        df = pd.read_csv(path)

        dob = pd.to_datetime(df["date_of_birth"])
        registration = pd.to_datetime(
            df["registration_date"]
        )

        assert (dob <= registration).all(), (
            f"Invalid patient chronology in {path}"
        )