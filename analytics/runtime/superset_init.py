"""Initialize Superset; import the exported dashboard only if it is absent.

Import uses real REST handlers, with credentials injected into the ZIP in memory.
Existing dashboards, charts, connections, accounts and passwords are preserved.
"""
import io
import json
import os
from pathlib import Path
import subprocess
import zipfile

TITLE = "Telecom Customer Churn Analytics"


def main():
    subprocess.run(["superset", "db", "upgrade"], check=True)
    from superset.app import create_app
    app = create_app()
    with app.app_context():
        username = os.environ.get("SUPERSET_ADMIN_USERNAME", "admin")
        sm = app.appbuilder.sm
        role = sm.find_role("Admin")
        user = sm.find_user(username=username)
        if user:
            if role not in user.roles:
                raise RuntimeError("Configured Superset user is not an Admin")
        else:
            if sm.get_all_users():
                raise RuntimeError("Set SUPERSET_ADMIN_USERNAME to an existing Admin for migration")
            password = os.environ.get("SUPERSET_ADMIN_PASSWORD")
            if not password:
                raise RuntimeError("SUPERSET_ADMIN_PASSWORD is required for a fresh installation")
            user = sm.add_user(username, "Analytics", "Admin",
                               os.environ["SUPERSET_ADMIN_EMAIL"], role, password=password)
            if not user:
                raise RuntimeError("Superset Admin creation failed")
        user_id = user.id
    subprocess.run(["superset", "init"], check=True)
    with app.app_context():
        from superset import db
        from superset.models.dashboard import Dashboard
        dashboards = db.session.query(Dashboard).filter_by(dashboard_title=TITLE).all()
        if len(dashboards) > 1:
            raise RuntimeError("Ambiguous dashboards: refusing import")
        if dashboards:
            print("Existing Superset dashboard preserved; no import performed")
            return

        import yaml
        from sqlalchemy.engine.url import URL
        export_path = Path(os.environ.get("SUPERSET_DASHBOARD_EXPORT",
                                         "/opt/exports/telecom_customer_churn_analytics.zip"))
        archive_bytes = io.BytesIO()
        uri = URL.create("postgresql+psycopg2", username="telecom",
                         password=os.environ["POSTGRES_PASSWORD"],
                         host=os.environ.get("POSTGRES_HOST", "postgres"),
                         port=int(os.environ.get("POSTGRES_PORT", "5432")),
                         database="telecom_analytics").render_as_string(hide_password=False)
        with zipfile.ZipFile(export_path) as source, zipfile.ZipFile(
                archive_bytes, "w", zipfile.ZIP_DEFLATED) as target:
            for name in source.namelist():
                body = source.read(name)
                if "/databases/" in name and name.endswith(".yaml"):
                    config = yaml.safe_load(body)
                    config["sqlalchemy_uri"] = uri
                    config["password"] = os.environ["POSTGRES_PASSWORD"]
                    body = yaml.safe_dump(config).encode()
                target.writestr(name, body)
        archive_bytes.seek(0)
        # This affects only the private test app, not the running web server.
        app.config["WTF_CSRF_ENABLED"] = False
        client = app.test_client()
        with client.session_transaction() as session:
            session["_user_id"] = str(user_id)
            session["_fresh"] = True
        response = client.post("/api/v1/dashboard/import/", data={
            "formData": (archive_bytes, export_path.name), "overwrite": "false"},
            content_type="multipart/form-data")
        if response.status_code != 200:
            # Import errors can contain connection information; never print the body.
            raise RuntimeError(f"Superset import failed with HTTP {response.status_code}")
        db.session.expire_all()
        dashboard = db.session.query(Dashboard).filter_by(dashboard_title=TITLE).one()
        if len(dashboard.slices) != 14:
            raise RuntimeError("Imported dashboard does not contain 14 charts")
        risk = next(c for c in dashboard.slices if c.slice_name == "At Risk Customers List")
        params = json.loads(risk.params)
        if ("risk_percentage" in params["all_columns"]
                or params["column_config"]["churn_probability"]["d3NumberFormat"] != ".2%"):
            raise RuntimeError("Imported risk table does not match the current dashboard")
        print("Superset dashboard imported: 14 charts; PostgreSQL tables must be populated separately")


if __name__ == "__main__":
    main()
