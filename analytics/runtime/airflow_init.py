"""Initialize metadata and an Admin once, without changing existing accounts."""
import os
import subprocess


def main():
    subprocess.run(["airflow", "db", "migrate"], check=True)
    from airflow.providers.fab.auth_manager.cli_commands.utils import get_application_builder
    with get_application_builder() as builder:
        username = os.environ.get("AIRFLOW_ADMIN_USERNAME", "admin")
        user = builder.sm.find_user(username=username)
        role = builder.sm.find_role("Admin")
        if user:
            if role not in user.roles:
                raise RuntimeError("Configured Airflow user is not an Admin")
            print("Existing Airflow Admin preserved")
            return
        if builder.sm.get_all_users():
            raise RuntimeError("Set AIRFLOW_ADMIN_USERNAME to an existing Admin for migration")
        password = os.environ.get("AIRFLOW_ADMIN_PASSWORD")
        if not password:
            raise RuntimeError("AIRFLOW_ADMIN_PASSWORD is required for a fresh installation")
        if not builder.sm.add_user(username, "Analytics", "Admin",
                                   os.environ["AIRFLOW_ADMIN_EMAIL"], role, password=password):
            raise RuntimeError("Airflow Admin creation failed")
        print("Airflow metadata and Admin initialized")


if __name__ == "__main__":
    main()
