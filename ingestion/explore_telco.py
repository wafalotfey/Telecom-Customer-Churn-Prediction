import pandas as pd

df = pd.read_csv("data/raw/WA_Fn-UseC_-Telco-Customer-Churn.csv")
print(df.shape)
print(df.columns.tolist())
print(df.dtypes)
print(df.isnull().sum())
numeric_total = pd.to_numeric(df["TotalCharges"], errors="coerce")
print(numeric_total.isnull().sum())
print(df[numeric_total.isnull()][["customerID", "tenure", "TotalCharges"]])
print(df["customerID"].str.match(r"^\d{4}-[A-Z]{5}$").all())
print(df["customerID"].is_unique)
print(df["Churn"].value_counts())