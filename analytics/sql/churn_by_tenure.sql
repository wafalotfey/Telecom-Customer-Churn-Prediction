WITH customer_segments AS (
    SELECT *,
        CASE
            WHEN tenure <= 12 THEN '0-12 months'
            WHEN tenure <= 24 THEN '13-24 months'
            WHEN tenure <= 48 THEN '25-48 months'
            ELSE '49+ months'
        END AS tenure_group
    FROM customer_analytics
)

SELECT
    tenure_group,

    COUNT(*) AS total_customers,

    SUM(CASE WHEN churn = 'Yes'
        THEN 1 ELSE 0 END) AS churned_customers,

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

    ROUND(
        SUM(CASE WHEN churn = 'No' AND prediction = 1
        THEN monthly_charges ELSE 0 END), 2
    ) AS monthly_revenue_at_risk

FROM customer_segments

GROUP BY tenure_group

ORDER BY actual_churn_rate DESC