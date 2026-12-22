#!/bin/bash
# Download the pinned release binaries of the monitoring stack into $BIN_DIR
# (required), each checked against its pinned sha256: Prometheus,
# node-exporter and process-exporter from their GitHub releases, Grafana
# from Grafana's download site. Binaries already present are kept. Linux
# amd64 only. run_binaries.sh calls it.
#
#   BIN_DIR=$BIN_DIR deployment/monitoring/fetch_binaries.sh
set -euo pipefail
BIN_DIR=${BIN_DIR:?set BIN_DIR}
mkdir -p "$BIN_DIR"
GH=https://github.com

# file installed in BIN_DIR | url | sha256 of the download | path inside the archive (DIR: the whole directory)
PINS=(
  "prometheus-3.5.0|$GH/prometheus/prometheus/releases/download/v3.5.0/prometheus-3.5.0.linux-amd64.tar.gz|e811827af26d822afb09a4f28314f61b618b12cff5369835a67f674d8b46f39a|prometheus-3.5.0.linux-amd64/prometheus"
  "node_exporter-1.12.1|$GH/prometheus/node_exporter/releases/download/v1.12.1/node_exporter-1.12.1.linux-amd64.tar.gz|b51d8a76aa2a9156a55d501aca6276fae09e262259a5e4e831d2c2222f084e63|node_exporter-1.12.1.linux-amd64/node_exporter"
  "process-exporter-0.8.7|$GH/ncabatoff/process-exporter/releases/download/v0.8.7/process-exporter-0.8.7.linux-amd64.tar.gz|6d274cca5e94c6a25e55ec05762a472561859ce0a05b984aaedb67dd857ceee2|process-exporter-0.8.7.linux-amd64/process-exporter"
  "grafana-12.4.14|https://dl.grafana.com/oss/release/grafana-12.4.14.linux-amd64.tar.gz|c19ea4f993bba6e88c1269502c5bed8f8a717d82a6f43b8cc3ee9c960bb5c462|DIR"
)

for pin in "${PINS[@]}"; do
  IFS='|' read -r file url sha inner <<<"$pin"
  if [ -e "$BIN_DIR/$file" ]; then echo "have $BIN_DIR/$file"; continue; fi
  tmp=$(mktemp -d)
  echo "fetch $file: $url"
  curl -fsSL --retry 3 -o "$tmp/archive.tar.gz" "$url"
  echo "$sha  $tmp/archive.tar.gz" | sha256sum -c --quiet - || { echo "checksum mismatch for $file" >&2; rm -rf "$tmp"; exit 1; }
  mkdir "$tmp/x"
  tar xzf "$tmp/archive.tar.gz" -C "$tmp/x"
  if [ "$inner" = DIR ]; then
    mv "$tmp/x/"* "$BIN_DIR/$file"
  else
    install -m 0755 "$tmp/x/$inner" "$BIN_DIR/$file"
  fi
  rm -rf "$tmp"
  echo "installed $BIN_DIR/$file"
done
