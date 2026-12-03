SELECT
    COUNT(*) AS total_customers,

    SUM(CASE WHEN churn = 'Yes'
        THEN 1 ELSE 0 END) AS churned_customers,

    SUM(CASE WHEN churn = 'No'
        THEN 1 ELSE 0 END) AS retained_customers,

    ROUND(
        100.0 * SUM(CASE WHEN churn = 'Yes'
        THEN 1 ELSE 0 END) / COUNT(*), 2
    ) AS actual_churn_rate,

    SUM(CASE WHEN prediction = 1
        THEN 1 ELSE 0 END) AS predicted_churn_customers,

    ROUND(
        100.0 * SUM(CASE WHEN prediction = 1
        THEN 1 ELSE 0 END) / COUNT(*), 2
    ) AS predicted_churn_rate,

    SUM(CASE WHEN churn = 'No' AND prediction = 1
        THEN 1 ELSE 0 END) AS at_risk_customers,

    ROUND(AVG(monthly_charges), 2)
        AS avg_monthly_charges,

    ROUND(SUM(CASE
        WHEN churn = 'No' AND prediction = 1
        THEN monthly_charges ELSE 0 END), 2
    ) AS monthly_revenue_at_risk

FROM customer_analytics