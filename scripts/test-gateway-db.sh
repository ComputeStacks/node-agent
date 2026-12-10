#!/usr/bin/env bash
# Runs the gateway's database-backed tests against a throwaway postgres:18
# container. Extra arguments go to `go test` (e.g. -run Enroll -v).
set -euo pipefail

cd "$(dirname "$0")/.."

image=postgres:18
name="cs-gateway-test-$$"
port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')

cleanup() { docker rm -f "$name" >/dev/null 2>&1 || true; }
trap cleanup EXIT

docker run -d --name "$name" -e POSTGRES_PASSWORD=test -e POSTGRES_DB=gateway_test \
  -p "127.0.0.1:${port}:5432" "$image" >/dev/null

for _ in $(seq 1 60); do
  if docker exec "$name" pg_isready -U postgres -d gateway_test -h 127.0.0.1 >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
docker exec "$name" pg_isready -U postgres -d gateway_test -h 127.0.0.1 >/dev/null

docker exec -i "$name" psql -q -v ON_ERROR_STOP=1 -U postgres -d gateway_test < gateway/testdata/schema.sql

export FLEET_TEST_DATABASE_URL="postgres://postgres:test@127.0.0.1:${port}/gateway_test?sslmode=disable"
go test -count=1 "$@" ./gateway/...
