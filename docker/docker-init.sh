#!/bin/bash
set -eu

superset db upgrade
superset init

python - <<'PY'
import os
from superset.app import create_app

app = create_app()
with app.app_context():
    security_manager = app.appbuilder.sm
    username = os.environ["SUPERSET_ADMIN_USERNAME"]
    if security_manager.find_user(username=username) is None:
        role = security_manager.find_role("Admin")
        if role is None:
            raise RuntimeError("Superset Admin role was not initialized")
        created = security_manager.add_user(
            username=username,
            first_name=os.environ["SUPERSET_ADMIN_FIRSTNAME"],
            last_name=os.environ["SUPERSET_ADMIN_LASTNAME"],
            email=os.environ["SUPERSET_ADMIN_EMAIL"],
            role=role,
            password=os.environ["SUPERSET_ADMIN_PASSWORD"],
        )
        if not created:
            raise RuntimeError("Could not create the configured Superset admin")
PY
