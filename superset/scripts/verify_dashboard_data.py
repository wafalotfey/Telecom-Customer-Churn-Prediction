"""Execute every saved dashboard query, without changing chart configuration.

Run beside finalize_dashboard.py; supports its HTTP or local Admin transport.
Only aggregate values, object IDs and validation flags are written to the report.
"""
import argparse
import hashlib
import json
from pathlib import Path

from finalize_dashboard import API, EXPECTED, TITLE, unique


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-user")
    parser.add_argument("--output", type=Path, default=Path("/tmp/dashboard_data_validation.json"))
    args = parser.parse_args()
    api = API(args.local_user)
    dashboard = unique(api.all("dashboard"), lambda d: d["dashboard_title"] == TITLE, "dashboard")
    assert dashboard, "Dashboard not found"
    did = dashboard["id"]
    info = api.call("GET", f"/dashboard/{did}")["result"]
    charts = api.call("GET", f"/dashboard/{did}/charts")["result"]
    assert len(charts) == 14, "Expected exactly 14 dashboard charts"
    datasets = api.all("dataset")
    tables = {"global_kpis", "customer_analytics", "churn_by_contract", "churn_by_internet_service",
              "churn_by_tenure", "at_risk_customers"}
    selected = [d for d in datasets if d["table_name"] in tables]
    assert len(selected) == 6 and {d["table_name"] for d in selected} == tables
    report = {"dashboard_id": did, "dataset_ids": {d["table_name"]: d["id"] for d in selected},
              "chart_ids": {c["slice_name"]: c["id"] for c in charts},
              "position_sha256": hashlib.sha256((info.get("position_json") or "").encode()).hexdigest(),
              "kpi_values": {}, "queries": {}}
    for chart in charts:
        name = chart["slice_name"]
        saved = api.call("GET", f"/chart/{chart['id']}")["result"]
        context = json.loads(saved["query_context"])
        context["force"] = True
        result = api.call("POST", "/chart/data", context)["result"]
        assert result and all(not r.get("error") and r.get("status") != "failed" for r in result), name
        data = result[0]["data"]
        assert data, f"No data: {name}"
        if name in EXPECTED:
            column, expected = EXPECTED[name]
            value = float(data[0][column])
            assert abs(value - expected) < 0.005, f"KPI mismatch: {name}"
            report["kpi_values"][name] = value
        elif name.startswith("Churn Rate by "):
            assert len(data) == (4 if name.endswith("Tenure") else 3)
            for row in data:
                for label in ("Actual churn (%)", "Predicted churn (%)"):
                    assert 0 <= float(row[label]) <= 100
        elif name == "Customer Churn Distribution":
            counts = {r["churn"]: r["Customers"] for r in data}
            assert counts == {"Yes": 1869, "No": 5174}
            report["distribution"] = counts
        elif name == "At Risk Customers List":
            assert len(data) == 1285
            assert len({r["client_id"] for r in data}) == 1285
            probabilities = [r["churn_probability"] for r in data]
            assert probabilities == sorted(probabilities, reverse=True)
            assert all(p is not None and 0 <= p <= 1 for p in probabilities)
            params = json.loads(saved["params"])
            assert "risk_percentage" not in params["all_columns"]
            assert all("risk_percentage" not in r for r in data)
            assert params["column_config"]["churn_probability"]["d3NumberFormat"] == ".2%"
            report.update(at_risk_rows=1285, risk_sort_descending=True,
                          risk_table_columns=params["all_columns"], churn_probability_format=".2%")
        else:
            raise AssertionError("Unexpected chart in dashboard")
        report["queries"][name] = {"passed": True, "rows": len(data)}
        print(f"PASS: {name} ({len(data)} rows)", flush=True)
    assert len(report["kpi_values"]) == 9
    report["passed"] = True
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print("PASS: 14 saved chart queries, 6 datasets, 9 reference KPIs and 1285 at-risk customers")


if __name__ == "__main__":
    main()
