
USE carebridge;

-- 1. Patient Analytics (privacy-safe: excludes name and date of birth)
CREATE OR REPLACE VIEW analytics_patient_view AS
SELECT
    patient_id,
    city,
    registration_date,
    source_system,
    updated_at
FROM patients;

-- 2. Clinic Performance
CREATE OR REPLACE VIEW clinic_performance AS
SELECT
    c.clinic_id,
    c.clinic_name,
    c.city,
    COUNT(DISTINCT a.appointment_id) AS total_appointments,
    COUNT(DISTINCT v.visit_id) AS total_visits
FROM clinics c
LEFT JOIN appointments a ON c.clinic_id = a.clinic_id
LEFT JOIN visits v ON c.clinic_id = v.clinic_id
GROUP BY c.clinic_id, c.clinic_name, c.city;

-- 3. Appointment Status Summary
CREATE OR REPLACE VIEW appointment_summary AS
SELECT
    appointment_status,
    booking_channel,
    COUNT(*) AS total_appointments
FROM appointments
GROUP BY appointment_status, booking_channel;

-- 4. Monthly Revenue
CREATE OR REPLACE VIEW monthly_revenue AS
SELECT
    DATE_FORMAT(bill_date, '%Y-%m') AS revenue_month,
    COUNT(*) AS total_bills,
    SUM(gross_amount) AS gross_revenue,
    SUM(discount_amount) AS total_discount,
    SUM(net_amount) AS net_revenue
FROM billing
GROUP BY DATE_FORMAT(bill_date, '%Y-%m');

-- 5. Payment Collection Summary
CREATE OR REPLACE VIEW payment_collection_summary AS
SELECT
    b.bill_id,
    b.bill_date,
    b.net_amount,
    COALESCE(
        SUM(
            CASE
                WHEN p.payment_status = 'SUCCESS'
                THEN p.payment_amount
                ELSE 0
            END
        ), 0
    ) AS amount_paid,
    b.net_amount - COALESCE(
        SUM(
            CASE
                WHEN p.payment_status = 'SUCCESS'
                THEN p.payment_amount
                ELSE 0
            END
        ), 0
    ) AS outstanding_amount
FROM billing b
LEFT JOIN payments p ON b.bill_id = p.bill_id
GROUP BY b.bill_id, b.bill_date, b.net_amount;

-- 6. Clinic-wise Revenue
CREATE OR REPLACE VIEW clinic_revenue AS
SELECT
    c.clinic_id,
    c.clinic_name,
    COUNT(DISTINCT b.bill_id) AS total_bills,
    SUM(b.net_amount) AS total_net_revenue
FROM clinics c
JOIN visits v ON c.clinic_id = v.clinic_id
JOIN billing b ON v.visit_id = b.visit_id
GROUP BY c.clinic_id, c.clinic_name;

-- 7. Payment Status Summary
CREATE OR REPLACE VIEW payment_status_summary AS
SELECT
    payment_status,
    COUNT(*) AS payment_count,
    SUM(payment_amount) AS total_payment_amount
FROM payments
GROUP BY payment_status;
