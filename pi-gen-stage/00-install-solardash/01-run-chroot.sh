#!/bin/bash -e
# Rulează în chroot-ul imaginii, în timpul build-ului pi-gen.

install -d "${ROOTFS_DIR}/opt/solardash"
install -d "${ROOTFS_DIR}/opt/solardash/data"

install -m 644 files/solardash_app.py "${ROOTFS_DIR}/opt/solardash/solardash_app.py"
install -m 644 files/solardash.service "${ROOTFS_DIR}/etc/systemd/system/solardash.service"

on_chroot << EOF
python3 -m venv /opt/solardash/venv
/opt/solardash/venv/bin/pip install --upgrade pip wheel
/opt/solardash/venv/bin/pip install flask pyserial bleak paho-mqtt

# NetworkManager gestionează rețeaua (necesar pentru AP-ul "solardash")
systemctl enable NetworkManager
systemctl disable dhcpcd || true

# Grup dialout/bluetooth pentru user implicit (dacă există)
usermod -aG dialout,bluetooth root || true

systemctl enable solardash.service

echo "solardash" > /etc/hostname
sed -i "s/127.0.1.1.*/127.0.1.1\tsolardash/" /etc/hosts || true
EOF
