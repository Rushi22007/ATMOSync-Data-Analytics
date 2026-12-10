FROM apache/superset:6.1.0

USER root

# Add only the pinned database drivers to the dependencies in the base image.
RUN uv pip install --python /app/.venv/bin/python --no-cache \
    "psycopg2-binary==2.9.10" \
    "snowflake-sqlalchemy==1.11.1"

COPY --chown=superset python/superset_config.py /app/pythonpath/superset_config.py
COPY --chown=superset deployment/superset/assets/atmosync-logo.svg /app/superset/static/assets/images/atmosync-logo.svg
COPY --chown=superset deployment/superset/assets/atmosync-logo-dark.svg /app/superset/static/assets/images/atmosync-logo-dark.svg
COPY --chown=superset deployment/superset/assets/atmosync-mark.svg /app/superset/static/assets/images/atmosync-mark.svg
COPY --chown=superset docker/docker-init.sh /app/atmosync/docker-init.sh
COPY --chown=superset docker/docker-bootstrap.sh /app/atmosync/docker-bootstrap.sh
COPY --chown=superset python/superset_register.py /app/atmosync/superset_register.py
COPY --chown=superset python/create_superset_dashboards.py /app/atmosync/create_superset_dashboards.py

RUN sed -i 's/\r$//' /app/atmosync/docker-init.sh /app/atmosync/docker-bootstrap.sh

USER superset
