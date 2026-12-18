#!/usr/bin/env bash
# Baixa (PhysioNet eegmmidb 1.0.0, sujeito S001, runs R01/R03/R05/R06) p/ datasets/
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p eegmmidb-S001
for run in R01 R03 R05 R06; do
  f="eegmmidb-S001/S001${run}.edf"
  if [ ! -s "$f" ]; then
    echo "baixando $f ..."
    curl -sL -o "$f" "https://physionet.org/files/eegmmidb/1.0.0/S001/S001${run}.edf"
  fi
done
ls -lh eegmmidb-S001/
sha256sum eegmmidb-S001/*.edf
