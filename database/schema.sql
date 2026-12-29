
CREATE DATABASE IF NOT EXISTS carebridge;
USE carebridge;

-- 1. Clinics
CREATE TABLE IF NOT EXISTS clinics (
    clinic_id VARCHAR(10) PRIMARY KEY,
    clinic_name VARCHAR(150) NOT NULL,
    city VARCHAR(100),
    region VARCHAR(100),
    active_flag TINYINT(1) DEFAULT 1
);

-- 2. Patients
CREATE TABLE IF NOT EXISTS patients (
    patient_id VARCHAR(10) PRIMARY KEY,
    full_name VARCHAR(150) NOT NULL,
    date_of_birth DATE,
    city VARCHAR(100),
    registration_date DATE,
    source_system VARCHAR(50),
    updated_at DATETIME
);

-- 3. Appointments
CREATE TABLE IF NOT EXISTS appointments (
    appointment_id VARCHAR(10) PRIMARY KEY,
    patient_id VARCHAR(10) NOT NULL,
    clinic_id VARCHAR(10) NOT NULL,
    appointment_datetime DATETIME,
    appointment_status VARCHAR(30),
    booking_channel VARCHAR(30),
    updated_at DATETIME,
    FOREIGN KEY (patient_id) REFERENCES patients(patient_id),
    FOREIGN KEY (clinic_id) REFERENCES clinics(clinic_id),
    INDEX idx_appointment_date (appointment_datetime),
    INDEX idx_appointment_status (appointment_status)
);

-- 4. Visits
CREATE TABLE IF NOT EXISTS visits (
    visit_id VARCHAR(10) PRIMARY KEY,
    appointment_id VARCHAR(10),
    patient_id VARCHAR(10) NOT NULL,
    clinic_id VARCHAR(10) NOT NULL,
    visit_datetime DATETIME,
    visit_type VARCHAR(50),
    visit_status VARCHAR(30),
    FOREIGN KEY (appointment_id) REFERENCES appointments(appointment_id),
    FOREIGN KEY (patient_id) REFERENCES patients(patient_id),
    FOREIGN KEY (clinic_id) REFERENCES clinics(clinic_id),
    INDEX idx_visit_date (visit_datetime)
);

-- 5. Billing
CREATE TABLE IF NOT EXISTS billing (
    bill_id VARCHAR(10) PRIMARY KEY,
    visit_id VARCHAR(10) NOT NULL,
    bill_date DATE,
    gross_amount DECIMAL(12,2),
    discount_amount DECIMAL(12,2),
    net_amount DECIMAL(12,2),
    bill_status VARCHAR(30),
    updated_at DATETIME,
    FOREIGN KEY (visit_id) REFERENCES visits(visit_id),
    INDEX idx_bill_date (bill_date)
);

-- 6. Payments
CREATE TABLE IF NOT EXISTS payments (
    payment_id VARCHAR(15) PRIMARY KEY,
    bill_id VARCHAR(10) NOT NULL,
    payment_datetime DATETIME,
    payment_amount DECIMAL(12,2),
    payment_status VARCHAR(30),
    payment_reference VARCHAR(50),
    FOREIGN KEY (bill_id) REFERENCES billing(bill_id),
    INDEX idx_payment_date (payment_datetime),
    INDEX idx_payment_status (payment_status)
);
