#!/bin/bash
# =============================================================================
# Patroni post_init hook – runs once on the bootstrapping primary
#
# Patroni calls this script after the PostgreSQL cluster is first initialised.
# It creates the application database and loads the schema.
#
# Environment: runs inside the patroni-1 container as the postgres OS user.
# The PostgreSQL server is already up and listening on 127.0.0.1:5432.
# =============================================================================
set -e

export PGHOST=127.0.0.1
export PGPORT=5432
export PGUSER=fi_admin
export PGPASSWORD=fi_secret

echo "[post_init] Creating fi_platform database..."
psql -d postgres -c "CREATE DATABASE fi_platform OWNER fi_admin;" \
    || echo "[post_init] fi_platform already exists – skipping."

echo "[post_init] Loading schema into fi_platform..."
psql -d fi_platform -f /etc/patroni/postgres-init.sql

echo "[post_init] Initialisation complete."
