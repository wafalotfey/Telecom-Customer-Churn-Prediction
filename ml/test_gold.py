import pandas as pd

df = pd.read_parquet("lakehouse/data/gold/usage_profiles")
print(df.shape)
print(df.columns.tolist())
print(df["churn"].value_counts())