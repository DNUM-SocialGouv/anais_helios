#!/bin/bash
# Pipeline Helios quotidienne (cron), indépendante de Staging :
#   1. Récupération des inputs : nettoyage du répertoire d'input, téléchargement SFTP des
#      'files_to_download' du metadata.yml (profil Helios) et déchiffrement des .gpg
#   2. Exécution de la pipeline locale (DuckDB + dbt run/test), export des vues
#      'files_to_upload' et dépôt sur le SFTP
# Chaque étape est relancée jusqu'à MAX_ATTEMPTS fois en cas d'échec.
#
# Les identifiants (SFTP_*, GPG_PASSPHRASE_*, mots de passe des bases) sont lus par la
# pipeline Python (python-dotenv) dans le .env du projet.
#
# Variables surchargeables : ANAIS_HOME, HELIOS_DIR, LOG_DIR, MAX_ATTEMPTS, RETRY_DELAY,
# DRY_RUN_UPLOAD=1 (simule le dépôt SFTP)

set -Eeuo pipefail

export HOME="${ANAIS_HOME:-/home/thoude}"
export PATH="$HOME/.local/bin:$HOME/.cargo/bin:/usr/local/bin:/usr/bin:/bin"
# Trousseau GPG contenant les clés privées SIICEA / SIVSS (cron ne le définit pas)
export GNUPGHOME="${GNUPGHOME:-$HOME/.gnupg}"

HELIOS_DIR="${HELIOS_DIR:-$HOME/anais_helios}"
LOG_DIR="${LOG_DIR:-$HOME/logs/anais}"
MAX_ATTEMPTS="${MAX_ATTEMPTS:-3}"
RETRY_DELAY="${RETRY_DELAY:-60}"
PROFILE="Helios"

mkdir -p "$LOG_DIR"
exec >> "$LOG_DIR/anais_helios_daily_cron.log" 2>&1

log() {
  echo "$(date '+%Y-%m-%d %H:%M:%S') $*"
}

trap 'log "ERROR at line $LINENO - command: $BASH_COMMAND"' ERR
trap 'rc=$?; log "END anais helios pipeline $([ "$rc" -eq 0 ] && echo SUCCESS || echo "FAILURE (code $rc)")"' EXIT

# Empêche deux exécutions simultanées (cron qui déborde sur le suivant, lancement manuel...)
exec 9> "$LOG_DIR/anais_helios_daily_cron.lock"
if ! flock -n 9; then
  log "Une exécution est déjà en cours, abandon."
  exit 1
fi

run_with_retry() {
  local attempt=1

  until "$@"; do
    log "Attempt $attempt/$MAX_ATTEMPTS failed: $*"
    if [ "$attempt" -ge "$MAX_ATTEMPTS" ]; then
      log "All attempts failed: $*"
      return 1
    fi
    attempt=$((attempt + 1))
    log "Retrying in $RETRY_DELAY seconds..."
    sleep "$RETRY_DELAY"
  done
}

log "============================================================"
log "START anais helios daily pipeline"
log "============================================================"

# Charge le profil si nécessaire pour uv / variables d'environnement
# ('set -u' désactivé : les .profile/.bashrc référencent souvent des variables non définies)
if [ -f "$HOME/.profile" ]; then
  set +u
  # shellcheck source=/dev/null
  . "$HOME/.profile"
  set -u
fi

# Pré-requis
for cmd in uv gpg flock; do
  if ! command -v "$cmd" > /dev/null; then
    log "Commande introuvable dans le PATH : $cmd"
    exit 1
  fi
done
if [ ! -f "$HELIOS_DIR/.env" ]; then
  log "Fichier .env introuvable : $HELIOS_DIR/.env"
  exit 1
fi
if ! gpg --batch --list-secret-keys 2> /dev/null | grep -q '^sec'; then
  log "Aucune clé privée GPG dans $GNUPGHOME : importer les clés SIICEA/SIVSS (gpg --import)."
  exit 1
fi

# La pipeline lit metadata.yml, profiles.yml et .env depuis le répertoire courant
cd "$HELIOS_DIR"

# Etape 1 : nettoyage + téléchargement SFTP + déchiffrement GPG des inputs Helios
log "Etape 1/2 : récupération des fichiers d'input ($PROFILE)"
run_with_retry uv run -m pipeline.utils.input_files --profile "$PROFILE" --clean

# Etape 2 : DuckDB + dbt + export csv + dépôt SFTP (inputs déjà récupérés à l'étape 1)
upload_args=(--use-sftp)
if [ "${DRY_RUN_UPLOAD:-0}" = "1" ]; then
  upload_args+=(--dry-run-upload)
fi
log "Etape 2/2 : exécution de la pipeline $PROFILE et dépôt SFTP"
run_with_retry uv run -m pipeline.run_local_with_sftp \
  --env local --profile "$PROFILE" --skip-download "${upload_args[@]}"
