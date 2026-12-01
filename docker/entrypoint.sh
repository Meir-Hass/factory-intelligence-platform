#!/bin/bash
# =============================================================================
# Container entrypoint – runs as root, fixes permissions, drops to postgres.
#
# Docker named volumes are created with root ownership and 755 permissions.
# PostgreSQL requires its data directory to be owned by the server OS user
# with mode 0700 (or 0750).  We fix this here before starting Patroni.
# =============================================================================
set -e

# Ensure data dir is owned by and writable only by postgres
chown -R postgres:postgres /var/lib/postgresql/data /var/run/postgresql
chmod 700 /var/lib/postgresql/data

# Drop root and exec Patroni as the postgres OS user
exec gosu postgres patroni /etc/patroni/patroni.yml
