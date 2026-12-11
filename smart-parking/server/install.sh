#!/usr/bin/env bash
set -euo pipefail
ROOT="$(cd "$(dirname "$0")" && pwd)"
sudo apt update
sudo apt install -y g++ make libsqlite3-dev
cd "$ROOT"
make
sudo useradd --system --home /opt/iot-pi-server --shell /usr/sbin/nologin iotserver 2>/dev/null || true
sudo mkdir -p /opt/iot-pi-server
sudo cp pi_server schema.sql /opt/iot-pi-server/
sudo cp "$ROOT/../giao dien/giaodienquanly.html" /opt/iot-pi-server/giaodienquanly.html
sudo chown -R iotserver:iotserver /opt/iot-pi-server
sudo cp iot-pi-server.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable iot-pi-server.service
sudo systemctl restart iot-pi-server.service
printf '\nInstalled. HTTP API: http://<pi-ip>:8081/api/slots\n'
