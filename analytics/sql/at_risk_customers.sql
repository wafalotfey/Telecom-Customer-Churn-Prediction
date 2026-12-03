SELECT
    client_id,
    contract,
    internet_service,
    tenure,
    monthly_charges,
    churn_probability,
    prediction,

    ROUND(churn_probability * 100, 2) AS risk_percentage,

    CASE
        WHEN churn_probability >= 0.80 THEN 'Critical'
        WHEN churn_probability >= 0.65 THEN 'High'
        ELSE 'Moderate'
    END AS risk_level

FROM customer_analytics

WHERE churn = 'No'
    AND prediction = 1

ORDER BY churn_probability DESC