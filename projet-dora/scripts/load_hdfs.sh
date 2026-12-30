#!/usr/bin/env bash
# Dépose datalake/ dans HDFS puis vérifie que rien ne manque.
# Usage : scripts/load_hdfs.sh <datalake_local> [--force]
set -euo pipefail

SRC="${1:?Usage : $0 <datalake_local> [--force]}"
SRC="${SRC%/}"
FORCE="${2:-}"
DEST="${DATALAKE:-/user/$(whoami)/datalake}"

for dir in raw/application_logs reference; do
  [[ -d "$SRC/$dir" ]] || { echo "Dossier absent : $SRC/$dir" >&2; exit 1; }
done

hdfs dfs -mkdir -p "$DEST"/{raw,reference,processed,audit}

for dir in raw/application_logs reference; do
  # raw n'est jamais écrasé sans demande explicite.
  if [[ "$FORCE" != "--force" ]] && hdfs dfs -test -d "$DEST/$dir" \
     && [[ -n "$(hdfs dfs -ls "$DEST/$dir")" ]]; then
    echo "Déjà présent, non rechargé : $DEST/$dir (--force pour recharger)"
  else
    echo "Chargement : $dir"
    hdfs dfs -put -f "$SRC/$dir" "$DEST/$(dirname "$dir" | sed 's/^\.$//')"
  fi

  local_files=$(find "$SRC/$dir" -type f | wc -l)
  local_bytes=$(find "$SRC/$dir" -type f -exec cat {} + | wc -c)
  read -r _ hdfs_files hdfs_bytes _ < <(hdfs dfs -count "$DEST/$dir")
  echo "  local : $((local_files)) fichiers, $((local_bytes)) octets"
  echo "  HDFS  : $hdfs_files fichiers, $hdfs_bytes octets"
  if (( local_files != hdfs_files || local_bytes != hdfs_bytes )); then
    echo "Écart détecté sur $dir : relancer avec --force" >&2
    exit 1
  fi
done
echo "Chargement vérifié : $DEST"
