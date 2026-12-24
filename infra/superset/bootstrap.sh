#!/bin/sh
# One-shot setup (Compose service superset-init, a Kubernetes Job on AWS):
# migrate the metadata database, create the local users, import the
# dashboards-as-code bundle (infra/superset/assets). Safe to re-run: imports
# overwrite, existing users are kept.
set -eu
superset db upgrade
# Before the users: init creates the built-in roles (Admin, Alpha, Gamma).
superset init
superset fab create-admin --username admin --firstname Lake --lastname Admin \
  --email admin@localhost --password "$SUPERSET_ADMIN_PASSWORD" || true
# Locally, `analyst` is a member of the Trino `analysts` group (groups.txt), so
# through Superset it sees what an analyst sees in Trino: pseudonyms, no text.
superset fab create-user --role Alpha --username analyst --firstname Data \
  --lastname Analyst --email analyst@localhost --password "$SUPERSET_ANALYST_PASSWORD" || true
rm -rf /tmp/firehose && cp -r /app/firehose/assets /tmp/firehose
(cd /tmp && python -m zipfile -c /tmp/firehose-assets.zip firehose)
superset import-dashboards -p /tmp/firehose-assets.zip -u admin
echo "superset bootstrap complete"
