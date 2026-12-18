#!/usr/bin/env bash
set -euo pipefail

COMPOSE_FILE="${COMPOSE_FILE:-infra/compose/docker-compose.yml}"
MIGRATIONS_DIR="${MIGRATIONS_DIR:-modules/persistence/src/db/migrations}"
DB_USER="${POSTGRES_USER:-hookgrid}"
DB_NAME="${POSTGRES_DB:-hookgrid}"

PSQL=(docker compose -f "$COMPOSE_FILE" exec -T postgres psql -U "$DB_USER" -d "$DB_NAME" -v ON_ERROR_STOP=1)

"${PSQL[@]}" -q <<'SQL'
CREATE TABLE IF NOT EXISTS schema_migrations (
  version TEXT PRIMARY KEY,
  checksum TEXT NOT NULL,
  applied_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
SQL

mapfile -t files < <(find "$MIGRATIONS_DIR" -maxdepth 1 -type f -name 'V*.sql' | LC_ALL=C sort)

if [ ${#files[@]} -eq 0 ]; then
  echo "No migration files found in $MIGRATIONS_DIR" >&2
  exit 1
fi

for file in "${files[@]}"; do
  version="$(basename "$file")"
  if [[ ! "$version" =~ ^V[0-9]{3}__[a-z0-9_]+\.sql$ ]]; then
    echo "ERROR: Invalid migration filename: $version" >&2
    exit 1
  fi

  checksum="$(sha256sum "$file" | awk '{print $1}')"
  existing="$("${PSQL[@]}" -tAc "SELECT checksum FROM schema_migrations WHERE version = '$version';")"

  if [ -n "$existing" ]; then
    if [ "$existing" != "$checksum" ]; then
      echo "ERROR: Migration $version was modified after being applied!" >&2
      echo "  recorded: $existing" >&2
      echo "  current:  $checksum" >&2
      exit 1
    fi
    echo "SKIP  $version (already applied)"
    continue
  fi

  echo "APPLY $version"
  {
    echo "BEGIN;"
    cat "$file"
    printf "\nINSERT INTO schema_migrations (version, checksum) VALUES ('%s', '%s');\n" "$version" "$checksum"
    echo "COMMIT;"
  } | "${PSQL[@]}" -q
done

echo "Migrations up to date."
