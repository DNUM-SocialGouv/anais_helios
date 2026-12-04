#!/bin/bash
# Pipeline ANAIS quotidienne (cron) :
#   1. Staging : nettoyage du répertoire d'input, téléchargement SFTP et déchiffrement GPG
#      ('files_to_download' du metadata.yml de Staging)
#   2. Staging : exécution de la pipeline locale (DuckDB + dbt)
#   3. Helios  : exécution de la pipeline locale, indépendante de Staging (téléchargement de
#      ses propres inputs SFTP, déchiffrement, DuckDB + dbt) + dépôt des exports sur le SFTP
# Chaque étape est relancée jusqu'à 3 fois en cas d'échec.

set -Eeuo pipefail
trap 'echo "ERROR at line $LINENO - command: $BASH_COMMAND"' ERR

export HOME="${ANAIS_HOME:-/home/thoude}"
export PATH="$HOME/.local/bin:/usr/local/bin:/usr/bin:/bin"

STAGING_DIR="${STAGING_DIR:-$HOME/anais_staging}"
HELIOS_DIR="${HELIOS_DIR:-$HOME/anais_helios}"
LOG_DIR="${LOG_DIR:-$HOME/logs/anais}"

mkdir -p "$LOG_DIR"
exec >> "$LOG_DIR/anais_daily_cron.log" 2>&1

run_with_retry() {
  local max_attempts=3
  local attempt=1

  until "$@"; do
    echo "Attempt $attempt failed: $*"
    if [ "$attempt" -ge "$max_attempts" ]; then
      echo "All attempts failed: $*"
      return 1
    fi
    attempt=$((attempt + 1))
    echo "Retrying in 10 seconds..."
    sleep 10
  done
}

# Charge le .env d'un projet (SFTP_*, GPG_PASSPHRASE_*, mots de passe des bases)
load_env() {
  local env_file="$1/.env"
  if [ ! -f "$env_file" ]; then
    echo "Fichier .env introuvable : $env_file"
    return 1
  fi
  set -a
  # shellcheck source=/dev/null
  source "$env_file"
  set +a
}

echo "============================================================"
echo "$(date '+%Y-%m-%d %H:%M:%S') START anais daily pipeline"
echo "============================================================"

# Charge le profil si nécessaire pour uv / variables d'environnement
if [ -f "$HOME/.profile" ]; then
  . "$HOME/.profile"
fi

# Etapes Staging (sous-shell : les variables du .env Staging ne sont pas transmises à Helios)
(
  load_env "$STAGING_DIR"
  cd "$STAGING_DIR"

  # Etape 1 : nettoyage + téléchargement SFTP + déchiffrement GPG des inputs Staging
  run_with_retry uv run -m pipeline.utils.input_files --profile Staging --clean

  # Etape 2 : exécution de Staging
  run_with_retry uv run -m pipeline.run_local_with_sftp --env local --profile Staging
)

# Etape 3 : exécution de Helios (téléchargement de ses propres inputs SFTP) + dépôt SFTP
(
  load_env "$HELIOS_DIR"
  cd "$HELIOS_DIR"
  run_with_retry uv run -m pipeline.run_local_with_sftp --env local --profile Helios --use-sftp
)

echo "============================================================"
echo "$(date '+%Y-%m-%d %H:%M:%S') END anais pipeline SUCCESS"
echo "============================================================"

