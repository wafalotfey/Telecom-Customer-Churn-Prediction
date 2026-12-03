"""Idempotent Superset 4.1 dashboard provisioning, using Superset REST handlers.

HTTP: SUPERSET_URL, SUPERSET_USERNAME, SUPERSET_PASSWORD (environment only).
Local container: --local-user USER uses an existing Admin and Flask's test client.
The latter changes no credentials or server settings; Docker access is required.
Existing PostgreSQL connection must already exist. No tables are written.
"""
import argparse
import io
import json
import os
from pathlib import Path
import zipfile

TITLE = "Telecom Customer Churn Analytics"
EXPECTED = {
    "Total Customers": ("total_customers", 7043),
    "Churned Customers": ("churned_customers", 1869),
    "Retained Customers": ("retained_customers", 5174),
    "Actual Churn Rate": ("actual_churn_rate", 26.54),
    "Predicted Churn Customers": ("predicted_churn_customers", 2809),
    "Predicted Churn Rate": ("predicted_churn_rate", 39.88),
    "At Risk Customers": ("at_risk_customers", 1285),
    "Monthly Revenue at Risk": ("monthly_revenue_at_risk", 94024.50),
    "Average Monthly Charges": ("avg_monthly_charges", 64.76),
}


class API:
    def __init__(self, local_user=None):
        self.local = bool(local_user)
        if self.local:
            from superset.app import create_app
            self.app = create_app()
            self.context = self.app.app_context()
            self.context.push()
            user = self.app.appbuilder.sm.find_user(username=local_user)
            if not user or "Admin" not in [r.name for r in user.roles]:
                raise RuntimeError("--local-user must name an existing Superset Admin")
            # Private test application only; the running web server is unaffected.
            self.app.config["WTF_CSRF_ENABLED"] = False
            self.client = self.app.test_client()
            with self.client.session_transaction() as session:
                session["_user_id"] = str(user.id)
                session["_fresh"] = True
        else:
            import requests
            self.client = requests.Session()
            self.url = os.environ.get("SUPERSET_URL", "http://localhost:8088").rstrip("/")
            auth = self.call("POST", "/security/login", {
                "username": os.environ["SUPERSET_USERNAME"],
                "password": os.environ["SUPERSET_PASSWORD"],
                "provider": "db", "refresh": True,
            })
            self.client.headers["Authorization"] = "Bearer " + auth["access_token"]
            csrf = self.call("GET", "/security/csrf_token/")["result"]
            self.client.headers.update({"X-CSRFToken": csrf, "Referer": self.url + "/"})

    def call(self, method, path, payload=None, raw=False):
        path = "/api/v1" + path
        if self.local:
            response = self.client.open(path, method=method, json=payload)
            content, status = response.data, response.status_code
        else:
            response = self.client.request(method, self.url + path, json=payload, timeout=180)
            content, status = response.content, response.status_code
        if not 200 <= status < 300:
            # Avoid emitting connection strings, credentials or customer query results.
            errors = json.loads(content) if content.startswith(b"{") else {}
            raise RuntimeError(f"{method} {path.split('?')[0]} HTTP {status}: "
                               f"{errors.get('message', 'request failed')}")
        return content if raw else json.loads(content)

    def all(self, resource):
        items, page = [], 0
        while True:
            q = json.dumps({"page": page, "page_size": 100})
            from urllib.parse import quote
            result = self.call("GET", f"/{resource}/?q={quote(q)}")
            items.extend(result["result"])
            if len(items) >= result["count"]:
                return items
            page += 1


def unique(items, predicate, label):
    matches = [x for x in items if predicate(x)]
    if len(matches) > 1:
        raise RuntimeError(f"Ambiguous existing {label}: refusing to create duplicates")
    return matches[0] if matches else None


def metric(column, label=None, aggregate="MAX"):
    return {"expressionType": "SIMPLE", "column": {"column_name": column},
            "aggregate": aggregate, "label": label or column,
            "hasCustomLabel": True, "optionName": "metric_" + column}


def query_context(dataset, form, columns=None, metrics=None, orderby=None, limit=10000):
    return {"datasource": {"id": dataset, "type": "table"}, "force": True,
            "queries": [{"columns": columns or [], "metrics": metrics or [],
                         "filters": [], "extras": {"having": "", "where": ""},
                         "time_range": "No filter", "row_limit": limit,
                         "orderby": orderby or [], "order_desc": True}],
            "form_data": form, "result_format": "json", "result_type": "full"}


def export(api, dashboard_id, destination):
    """Standard importable Superset ZIP, stripped of credentials and query caches."""
    import yaml
    from sqlalchemy.engine.url import make_url
    from urllib.parse import quote
    data = api.call("GET", f"/dashboard/export/?q={quote(json.dumps([dashboard_id]))}", raw=True)
    original_position = json.loads(api.call("GET", f"/dashboard/{dashboard_id}")["result"].get("position_json") or "{}")

    def portable_position(position):
        # Superset 4.1 identifies exported placements by UUID. Layouts created
        # through REST may contain only chartId; the exporter then appends a
        # second placement for every chart. Reuse its UUIDs in the original
        # placements and remove only those generated duplicate placements.
        chart_nodes = {key: node for key, node in position.items()
                       if isinstance(node, dict) and node.get("type") == "CHART"}
        uuids = {node["meta"]["chartId"]: node["meta"]["uuid"]
                 for node in chart_nodes.values() if node.get("meta", {}).get("uuid")}
        placed = {node["meta"]["chartId"] for key, node in chart_nodes.items()
                  if key in original_position}
        removed = set()
        for key, node in chart_nodes.items():
            chart_id = node["meta"]["chartId"]
            if key not in original_position and chart_id in placed:
                removed.add(key)
            else:
                if chart_id not in uuids:
                    raise RuntimeError("Missing chart UUID in dashboard export")
                node["meta"]["uuid"] = uuids[chart_id]
        for key in removed:
            del position[key]
        for key, node in list(position.items()):
            if not isinstance(node, dict):
                continue
            if "children" in node:
                node["children"] = [child for child in node["children"] if child not in removed]
            if key not in original_position and node.get("type") == "ROW" and not node.get("children"):
                del position[key]
                removed.add(key)
        for node in position.values():
            if isinstance(node, dict) and "children" in node:
                node["children"] = [child for child in node["children"] if child not in removed]
        return position

    def clean(value):
        if isinstance(value, dict):
            result = {}
            for key, item in value.items():
                if any(word in key.lower() for word in ("password", "secret", "token")):
                    result[key] = None
                elif key == "sqlalchemy_uri" and item:
                    result[key] = str(make_url(item)._replace(password=None))
                elif key == "encrypted_extra":
                    result[key] = "{}"
                elif key == "extra" and isinstance(item, str):
                    try:
                        result[key] = json.dumps(clean(json.loads(item)))
                    except ValueError:
                        raise RuntimeError("Cannot safely sanitize database extra")
                else:
                    result[key] = clean(item)
            return result
        if isinstance(value, list):
            return [clean(x) for x in value]
        return value
    with zipfile.ZipFile(io.BytesIO(data)) as source, zipfile.ZipFile(
            destination, "w", zipfile.ZIP_DEFLATED) as target:
        for name in source.namelist():
            body = source.read(name)
            if name.endswith((".yaml", ".yml")):
                payload = yaml.safe_load(body)
                if "/dashboards/" in name and payload.get("position"):
                    payload["position"] = portable_position(payload["position"])
                body = yaml.safe_dump(clean(payload), allow_unicode=True).encode()
            target.writestr(name, body)


def layout(charts, extras):
    position = {"DASHBOARD_VERSION_KEY": "v2",
                "ROOT_ID": {"id": "ROOT_ID", "type": "ROOT", "children": ["GRID_ID"]},
                "GRID_ID": {"id": "GRID_ID", "type": "GRID", "parents": ["ROOT_ID"], "children": []},
                "HEADER_ID": {"id": "HEADER_ID", "type": "HEADER", "meta": {"text": TITLE}}}
    def text(key, content, header=False):
        position["GRID_ID"]["children"].append(key)
        position[key] = {"id": key, "type": "HEADER" if header else "MARKDOWN",
                         "parents": ["ROOT_ID", "GRID_ID"], "children": [],
                         "meta": {"text": content, "code": content, "width": 12,
                                  "height": 8, "headerSize": "MEDIUM_HEADER",
                                  "background": "BACKGROUND_TRANSPARENT"}}
    def row(key, names, height):
        position["GRID_ID"]["children"].append(key)
        position[key] = {"id": key, "type": "ROW", "parents": ["ROOT_ID", "GRID_ID"],
                         "children": [], "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for name in names:
            chart = charts[name] if isinstance(name, str) else name
            cid = "CHART-" + str(chart["id"])
            position[key]["children"].append(cid)
            position[cid] = {"id": cid, "type": "CHART", "children": [],
                             "parents": ["ROOT_ID", "GRID_ID", key],
                             "meta": {"chartId": chart["id"], "sliceName": chart["slice_name"],
                                      "width": 12 // len(names), "height": height}}
    text("SECTION-KPI", "1. Global KPIs", True)
    row("ROW-KPI-1", ["Total Customers", "Churned Customers", "Retained Customers"], 25)
    row("ROW-KPI-2", ["Actual Churn Rate", "Predicted Churn Customers", "Predicted Churn Rate"], 25)
    row("ROW-KPI-3", ["At Risk Customers", "Monthly Revenue at Risk", "Average Monthly Charges"], 25)
    text("SECTION-SEGMENTS", "2. Churn by segment", True)
    text("NOTE-RATES", "Actual and predicted rates are shown in percent (0-100). Predictions are model outputs; they are not observed departures.")
    row("ROW-SEGMENTS", ["Churn Rate by Contract", "Churn Rate by Internet Service"], 52)
    row("ROW-TENURE", ["Churn Rate by Tenure"], 45)
    text("SECTION-DISTRIBUTION", "3. Customer distribution", True)
    row("ROW-DISTRIBUTION", ["Customer Churn Distribution"], 48)
    text("SECTION-RISK", "4. At-risk customers and retention decisions", True)
    text("NOTE-RISK", "Prioritize active customers by descending churn probability. Use monthly charges, contract and tenure to tailor retention outreach. Revenue at risk is monthly exposure, not a guaranteed loss. The table contains all at-risk customers with pagination.")
    row("ROW-RISK", ["At Risk Customers List"], 65)
    if extras:
        text("SECTION-EXISTING", "Additional existing charts", True)
        for i, chart in enumerate(extras):
            row(f"ROW-EXTRA-{i}", [chart], 45)
    return position


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--local-user")
    parser.add_argument("--database-name", default="Telecom Analytics")
    parser.add_argument("--output-dir", type=Path, default=Path("superset/exports"))
    parser.add_argument("--backup-before", type=Path,
                        help="Optional sanitized pre-update ZIP; must not already exist")
    parser.add_argument("--check-reference-kpis", action="store_true",
                        help="Assert reference snapshot values; omit after future pipeline refreshes")
    args = parser.parse_args()
    args.output_dir.mkdir(parents=True, exist_ok=True)
    api = API(args.local_user)
    database = unique(api.all("database"), lambda x: x["database_name"] == args.database_name, "database")
    if not database:
        raise RuntimeError("Create the PostgreSQL connection using environment credentials first")
    dashboard = unique(api.all("dashboard"), lambda x: x["dashboard_title"] == TITLE, "dashboard")
    if dashboard:
        if args.backup_before:
            if args.backup_before.exists():
                raise RuntimeError("Pre-update backup already exists; refusing to overwrite")
            args.backup_before.parent.mkdir(parents=True, exist_ok=True)
            export(api, dashboard["id"], args.backup_before)
    else:
        dashboard = api.call("POST", "/dashboard/", {"dashboard_title": TITLE})
    did = dashboard["id"]
    datasets = api.all("dataset")
    tables = ["global_kpis", "customer_analytics", "churn_by_contract",
              "churn_by_internet_service", "churn_by_tenure", "at_risk_customers"]
    ds = {}
    for table in tables:
        existing = unique(datasets, lambda x: x["table_name"] == table
                          and x["database"]["id"] == database["id"]
                          and x.get("schema") == "public", table)
        if not existing:
            existing = api.call("POST", "/dataset/", {"database": database["id"],
                                "schema": "public", "table_name": table})
        ds[table] = api.call("GET", f"/dataset/{existing['id']}")["result"]
    charts = api.all("chart")
    dashboard_info = api.call("GET", f"/dashboard/{did}")["result"]
    previous = api.call("GET", f"/dashboard/{did}/charts")["result"]
    managed, values = {}, {}

    def save(name, table, form, columns=None, metrics=None, orderby=None, limit=10000):
        dataset = ds[table]
        required = list(columns or [])
        required += [m["column"]["column_name"] for m in (metrics or [])]
        available = {c["column_name"] for c in dataset["columns"]}
        if not set(required) <= available:
            raise RuntimeError(f"Missing columns in {table}: {set(required) - available}")
        existing = unique(charts, lambda x: x["slice_name"] == name
                          and x["datasource_id"] == dataset["id"], name)
        base = json.loads(api.call("GET", f"/chart/{existing['id']}")["result"]["params"]) if existing else {}
        base.update({"datasource": f"{dataset['id']}__table", "adhoc_filters": [],
                     "time_range": "No filter", "color_scheme": "supersetColors"})
        base.update(form)
        context = query_context(dataset["id"], base, columns, metrics, orderby, limit)
        memberships = set(base.get("dashboards", [])) | {did}
        if existing:
            info = api.call("GET", f"/chart/{existing['id']}")["result"]
            memberships.update(d["id"] for d in info.get("dashboards", []))
        base["dashboards"] = sorted(memberships)
        payload = {"slice_name": name, "viz_type": base["viz_type"],
                   "datasource_id": dataset["id"], "datasource_type": "table",
                   "params": json.dumps(base), "query_context": json.dumps(context),
                   "dashboards": sorted(memberships)}
        if existing:
            api.call("PUT", f"/chart/{existing['id']}", payload)
            chart = existing
        else:
            chart = api.call("POST", "/chart/", payload)
            chart["slice_name"] = name
        managed[name] = chart
        result = api.call("POST", "/chart/data", context)["result"]
        if not result or any(r.get("error") or r.get("status") == "failed" for r in result):
            raise RuntimeError(f"Chart query failed: {name}")
        data = result[0].get("data", [])
        if not data:
            raise RuntimeError(f"Chart returned no rows: {name}")
        print(f"OK chart {chart['id']}: {name} ({len(data)} rows)", flush=True)
        return data

    for name, (column, expected) in EXPECTED.items():
        m = metric(column)
        rate = column.endswith("_rate")
        form = {"viz_type": "big_number_total", "metric": m,
                "y_axis_format": ",.2f" if rate or column in ("monthly_revenue_at_risk", "avg_monthly_charges") else ",d",
                "header_font_size": 0.35, "subheader_font_size": 0.14}
        if rate:
            form["subheader"] = "Actual customer churn rate (%)" if column == "actual_churn_rate" else "Predicted customer churn rate (%)"
        data = save(name, "global_kpis", form, metrics=[m])
        value = float(data[0][column])
        if args.check_reference_kpis and abs(value - expected) > 0.005:
            raise RuntimeError(f"KPI mismatch {name}: {value} != {expected}")
        values[name] = value
    for name, table, column in [
        ("Churn Rate by Contract", "churn_by_contract", "contract"),
        ("Churn Rate by Internet Service", "churn_by_internet_service", "internet_service"),
        ("Churn Rate by Tenure", "churn_by_tenure", "tenure_group"),
    ]:
        metrics = [metric("actual_churn_rate", "Actual churn (%)"),
                   metric("predicted_churn_rate", "Predicted churn (%)")]
        data = save(name, table, {"viz_type": "echarts_timeseries_bar", "x_axis": column,
                    "metrics": metrics, "groupby": [], "orientation": "vertical",
                    "stack": None, "show_legend": True, "legendType": "plain",
                    "legendOrientation": "top", "show_value": True,
                    "y_axis_format": ".2f", "y_axis_title": "Churn rate (%)",
                    "y_axis_title_margin": 55, "x_axis_title_margin": 30,
                    "y_axis_bounds": [0, 100], "x_axis_title": "Tenure (months)" if column == "tenure_group" else column.replace("_", " ").title(),
                    "x_axis_sort": column, "x_axis_sort_asc": True,
                    "x_axis_label_rotation": 0, "rich_tooltip": True,
                    "tooltipTimeFormat": "smart_date", "truncateXAxis": False,
                    "row_limit": 1000}, columns=[column], metrics=metrics, orderby=[[column, True]])
        if any(not 0 <= float(row[m["label"]]) <= 100 for row in data for m in metrics):
            raise RuntimeError("Segment rate outside 0-100")
    count = metric("client_id", "Customers", "COUNT")
    distribution = save("Customer Churn Distribution", "customer_analytics",
                         {"viz_type": "pie", "groupby": ["churn"], "metric": count,
                          "show_legend": True, "show_labels": True,
                          "label_type": "key_percent", "number_format": ",d",
                          "donut": True, "innerRadius": 55,
                          "outerRadius": 85, "labels_outside": True,
                          "legendOrientation": "bottom", "color_scheme": "supersetColors"},
                         columns=["churn"], metrics=[count])
    distribution_counts = {row["churn"]: row["Customers"] for row in distribution}
    if distribution_counts != {"Yes": int(values["Churned Customers"]), "No": int(values["Retained Customers"])}:
        raise RuntimeError("Customer distribution does not match KPI counts")
    columns = ["client_id", "contract", "internet_service", "tenure", "monthly_charges",
               "churn_probability", "risk_level", "prediction"]
    risk = save("At Risk Customers List", "at_risk_customers",
                {"viz_type": "table", "query_mode": "raw", "all_columns": columns,
                 "order_by_cols": [json.dumps(["churn_probability", False])],
                 "row_limit": 100000, "page_length": 20,
                 "include_search": True, "server_pagination": False,
                 "table_timestamp_format": "smart_date",
                 "column_config": {"monthly_charges": {"d3NumberFormat": ",.2f"},
                                   "churn_probability": {"d3NumberFormat": ".2%"}},
                 "percent_metrics": [], "show_cell_bars": False},
                columns=columns, orderby=[["churn_probability", False]], limit=100000)
    probabilities = [r["churn_probability"] for r in risk]
    if probabilities != sorted(probabilities, reverse=True) or len(risk) != int(values["At Risk Customers"]):
        raise RuntimeError("Risk list count/order mismatch")
    risk_chart = api.call("GET", f"/chart/{managed['At Risk Customers List']['id']}")["result"]
    risk_params = json.loads(risk_chart["params"])
    risk_context = json.loads(risk_chart["query_context"])
    if (risk_params["all_columns"] != columns
            or risk_context["queries"][0]["columns"] != columns
            or "risk_percentage" in risk_params.get("column_config", {})
            or risk_params["column_config"]["churn_probability"]["d3NumberFormat"] != ".2%"
            or risk_context["queries"][0]["orderby"] != [["churn_probability", False]]
            or any("risk_percentage" in row for row in risk)):
        raise RuntimeError("Saved risk table columns, percentage format or ordering mismatch")
    extras = [x for x in previous if x["id"] not in {c["id"] for c in managed.values()}]
    positions = layout(managed, extras)
    metadata = json.loads(dashboard_info.get("json_metadata") or "{}")
    metadata.update({"color_scheme": "supersetColors", "label_colors": {
        "Actual churn (%)": "#2563eb", "Predicted churn (%)": "#f59e0b",
        "Yes": "#ef4444", "No": "#10b981"}})
    api.call("PUT", f"/dashboard/{did}", {"position_json": json.dumps(positions),
             "json_metadata": json.dumps(metadata), "published": True})
    saved = api.call("GET", f"/dashboard/{did}/charts")["result"]
    if not {c["id"] for c in managed.values()} <= {c["id"] for c in saved}:
        raise RuntimeError("Dashboard is missing charts")
    export(api, did, args.output_dir / "telecom_customer_churn_analytics.zip")
    report = {"dashboard_id": did, "dashboard_title": TITLE,
              "dashboard_url": f"http://localhost:8088/superset/dashboard/{did}/",
              "dataset_ids": {t: d["id"] for t, d in ds.items()},
              "chart_ids": {n: c["id"] for n, c in managed.items()},
              "kpi_values": values, "distribution": distribution_counts,
              "at_risk_rows": len(risk), "risk_sort_descending": True,
              "risk_table_columns": columns, "churn_probability_format": ".2%",
              "risk_percentage_displayed": False,
              "chart_queries_passed": len(managed), "dashboard_chart_count": len(saved),
              "reference_kpis_checked": args.check_reference_kpis}
    (args.output_dir / "validation_report.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
