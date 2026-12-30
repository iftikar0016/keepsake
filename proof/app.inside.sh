#!/usr/bin/env bash
# What the machine "app" runs: Gitea and its Postgres beside each other, as on any small server. The first time it makes what they need.
set -Eeuo pipefail; ini=/data/gitea/conf/app.ini; mkdir -p /run/postgresql /data/gitea/conf /data/git
command -v postgres > /dev/null || apk add -q --no-cache postgresql17
chown postgres /run/postgresql
if [ ! -s /data/pg/PG_VERSION ]; then
  mkdir -p /data/pg; chown postgres /data/pg; su-exec postgres initdb -D /data/pg -A trust > /dev/null
  printf '%s\n' 'RUN_USER = git' 'WORK_PATH = /data/gitea' '[server]' 'HTTP_PORT = 3000' 'DISABLE_SSH = true' 'OFFLINE_MODE = true' \
    '[database]' 'DB_TYPE = postgres' 'HOST = 127.0.0.1:5432' 'NAME = gitea' 'USER = postgres' '[repository]' 'ROOT = /data/git/repositories' \
    '[security]' 'INSTALL_LOCK = true' '[log]' 'LEVEL = Warn' > $ini
  chown -R git:git /data/gitea /data/git
fi
su-exec postgres postgres -D /data/pg -c shared_buffers=256MB &
until su-exec postgres psql -c 'select 1' > /dev/null 2>&1; do sleep 0.1; done
su-exec postgres createdb gitea 2> /dev/null || true
export HOME=/data/git USER=git; exec su-exec git gitea web -c $ini
