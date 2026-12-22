#!/bin/sh
set -eu
docker compose up -d --wait
sh docker/redpanda/create_topics.sh
pgmigrate -d db -c "${DATABASE_URL:-postgresql://postgres:postgres@localhost:5435/hw}" -t latest migrate
python -m scripts.seed
