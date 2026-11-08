# Telco Customer Churn — Data Dictionary

Source: Kaggle Telco Customer Churn (`WA_Fn-UseC_-Telco-Customer-Churn.csv`), 7043 rows, 21 columns.

| Column | Type | Notes |
|---|---|---|
| customerID | string | Unique. Format `\d{4}-[A-Z]{5}` (e.g. 7590-VHVEG). Join key for CDR events. |
| gender | string | Male / Female |
| SeniorCitizen | int (0/1) | 1 = senior citizen |
| Partner | string | Yes/No |
| Dependents | string | Yes/No |
| tenure | int | Months as customer |
| PhoneService | string | Yes/No |
| MultipleLines | string | Yes/No/No phone service |
| InternetService | string | DSL / Fiber optic / No |
| OnlineSecurity | string | Yes/No/No internet service |
| OnlineBackup | string | Yes/No/No internet service |
| DeviceProtection | string | Yes/No/No internet service |
| TechSupport | string | Yes/No/No internet service |
| StreamingTV | string | Yes/No/No internet service |
| StreamingMovies | string | Yes/No/No internet service |
| Contract | string | Month-to-month / One year / Two year |
| PaperlessBilling | string | Yes/No |
| PaymentMethod | string | Electronic check / Mailed check / Bank transfer / Credit card |
| MonthlyCharges | float | Current monthly bill |
| TotalCharges | string (should be numeric) | 11 rows blank where tenure == 0 (new customers, not yet billed). Not caught by `isnull()` — detected via `pd.to_numeric(errors="coerce")`. |
| Churn | string (Yes/No) | Target label. ~26.5% Yes — moderately imbalanced. |
