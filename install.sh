#!/usr/bin/env bash
# ─────────────────────────────────────────────────────────────
# SolarDash — instalator automat pentru Raspberry Pi OS Bookworm
# Rulare: sudo bash install.sh
# Idempotent — poate fi rulat de mai multe ori în siguranță.
# ─────────────────────────────────────────────────────────────
set -euo pipefail

if [ "$(id -u)" -ne 0 ]; then
  echo "Rulează cu sudo: sudo bash install.sh"
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
APP_SRC="$SCRIPT_DIR/files/solardash_app.py"
SERVICE_SRC="$SCRIPT_DIR/files/solardash.service"
INSTALL_DIR="/opt/solardash"

if [ ! -f "$APP_SRC" ]; then
  echo "Nu găsesc $APP_SRC — rulează scriptul din interiorul folderului solardash-image."
  exit 1
fi

echo "==> [1/7] Actualizare pachete și instalare dependențe de sistem..."
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y --no-install-recommends \
  python3 python3-venv python3-pip \
  network-manager \
  bluetooth bluez \
  sqlite3 \
  git

# Pe unele imagini Raspberry Pi OS, dhcpcd e activ implicit și intră în
# conflict cu NetworkManager (necesar pentru AP-ul "solardash").
echo "==> [2/7] Configurare NetworkManager ca administrator unic de rețea..."
systemctl enable NetworkManager >/dev/null 2>&1 || true
systemctl start NetworkManager >/dev/null 2>&1 || true
if systemctl is-active --quiet dhcpcd 2>/dev/null; then
  systemctl disable --now dhcpcd || true
fi
raspi-config nonint do_wifi_country RO >/dev/null 2>&1 || true

echo "==> [3/7] Copiere aplicație în $INSTALL_DIR..."
mkdir -p "$INSTALL_DIR"
cp "$APP_SRC" "$INSTALL_DIR/solardash_app.py"
mkdir -p "$INSTALL_DIR/data"

echo "==> [4/7] Creare mediu virtual Python și instalare dependențe..."
python3 -m venv "$INSTALL_DIR/venv"
"$INSTALL_DIR/venv/bin/pip" install --upgrade pip wheel
"$INSTALL_DIR/venv/bin/pip" install flask pyserial bleak paho-mqtt

echo "==> [5/7] Permisiuni acces port serial / bluetooth..."
usermod -aG dialout,bluetooth root 2>/dev/null || true

echo "==> [6/7] Instalare serviciu systemd..."
cp "$SERVICE_SRC" /etc/systemd/system/solardash.service
systemctl daemon-reload
systemctl enable solardash.service
systemctl restart solardash.service

echo "==> [7/7] Setare hostname 'solardash' (opțional, ca la Volumio)..."
CURRENT_HOSTNAME="$(hostname)"
if [ "$CURRENT_HOSTNAME" != "solardash" ]; then
  raspi-config nonint do_hostname solardash >/dev/null 2>&1 || hostnamectl set-hostname solardash
fi

echo ""
echo "════════════════════════════════════════════════════════"
echo " SolarDash instalat și pornit."
echo " Status:   sudo systemctl status solardash"
echo " Loguri:   sudo journalctl -u solardash -f"
echo ""
echo " Dacă Pi-ul nu e conectat la nicio rețea WiFi cunoscută,"
echo " va porni automat hotspot-ul 'solardash' (fără parolă) pe"
echo " 192.168.1.1 — conectează-te acolo din telefon și deschide"
echo " http://192.168.1.1:5000 pentru a alege rețeaua WiFi de acasă."
echo ""
echo " Un repornire e recomandată acum: sudo reboot"
echo "════════════════════════════════════════════════════════"
