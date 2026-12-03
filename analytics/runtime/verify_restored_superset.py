"""Route only the copied Superset metadata to the isolated PostgreSQL clone."""
import os
import subprocess
import sys

from superset.app import create_app

if os.environ.get("ANALYTICS_RESTORE_REHEARSAL") != "1":
    raise RuntimeError("This script is restricted to the isolated restore rehearsal")

app = create_app()
with app.app_context():
    from superset import db
    from superset.models.core import Database
    from sqlalchemy.engine.url import URL
    connection = db.session.query(Database).filter_by(database_name="Telecom Analytics").one()
    password = connection.password
    assert password, "Copied Superset connection could not be decrypted"
    connection.set_sqlalchemy_uri(URL.create(
        "postgresql+psycopg2", username="telecom", password=password,
        host="postgres", port=5432, database="telecom_analytics"
    ).render_as_string(hide_password=False))
    db.session.commit()
subprocess.run([sys.executable, "/opt/superset-scripts/verify_dashboard_data.py",
                "--local-user", os.environ["SUPERSET_ADMIN_USERNAME"],
                "--output", "/reports/dashboard_restore.json"], check=True)
print("PASS: restored Superset metadata and all 14 chart queries use only isolated PostgreSQL")
