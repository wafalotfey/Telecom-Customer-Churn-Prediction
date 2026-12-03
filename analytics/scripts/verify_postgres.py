"""Read-only checks and ordered data fingerprints for Analytics persistence tests."""
import argparse
import json
from pathlib import Path
import subprocess

TABLES = {"customer_analytics": (7043, "client_id"), "global_kpis": (1, "total_customers"),
          "churn_by_contract": (3, "contract"), "churn_by_internet_service": (3, "internet_service"),
          "churn_by_tenure": (4, "tenure_group"), "at_risk_customers": (1285, "client_id")}
KPIS = {"total_customers": 7043, "churned_customers": 1869, "retained_customers": 5174,
        "actual_churn_rate": 26.54, "predicted_churn_customers": 2809,
        "predicted_churn_rate": 39.88, "at_risk_customers": 1285,
        "monthly_revenue_at_risk": 94024.5, "avg_monthly_charges": 64.76}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--container", default="telecom-postgres")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()

    def query(sql):
        result = subprocess.run(["docker", "exec", args.container, "psql", "-U", "telecom",
                                 "-d", "telecom_analytics", "-t", "-A", "-X", "-c", sql],
                                capture_output=True, text=True, check=True)
        return json.loads(result.stdout.strip())

    report = {"tables": {}}
    for table, (count, order) in TABLES.items():
        # Names come exclusively from the fixed allowlist above.
        result = query(f"SELECT json_build_object('rows',count(*),'ordered_md5',"
                       f"md5(string_agg(row_to_json(t)::text,'' ORDER BY {order}))) FROM public.{table} t")
        assert result["rows"] == count, f"Unexpected row count: {table}"
        report["tables"][table] = result
    kpis = query("SELECT row_to_json(t) FROM public.global_kpis t")
    for name, expected in KPIS.items():
        assert abs(float(kpis[name]) - expected) < 0.005, f"KPI mismatch: {name}"
    report["kpis"] = kpis
    risk = query("SELECT json_build_object('unique_clients',count(DISTINCT a.client_id),"
                 "'inconsistent',count(*) FILTER (WHERE c.client_id IS NULL OR c.churn IS DISTINCT FROM 'No' OR c.prediction IS DISTINCT FROM 1),"
                 "'invalid_probabilities',count(*) FILTER (WHERE a.churn_probability IS NULL OR a.churn_probability < 0 OR a.churn_probability > 1)) "
                 "FROM public.at_risk_customers a LEFT JOIN public.customer_analytics c USING(client_id)")
    assert risk == {"unique_clients": 1285, "inconsistent": 0, "invalid_probabilities": 0}
    report.update(risk_consistency=risk, passed=True)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print("PASS: six PostgreSQL tables, nine KPIs, risk consistency and ordered data fingerprints")


if __name__ == "__main__":
    main()
