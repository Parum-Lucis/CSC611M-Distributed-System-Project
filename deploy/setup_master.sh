#!/usr/bin/env bash
# One-time setup for the MASTER VM (Ubuntu Server 22.04/24.04 or Debian 12).
# Run from the folder that holds master.py:   bash setup_master.sh
# The master uses only the Python standard library, so it needs no pip packages.
set -euo pipefail
cd "$(dirname "$0")"

# Root logins (common on containers and course servers) often have no sudo installed.
SUDO=""
if [ "$(id -u)" -ne 0 ]; then SUDO="sudo"; fi
# No interactive prompts from apt (e.g. Ubuntu's "restart services?" dialog).
APT="$SUDO env DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=a apt-get"

$APT update
$APT install -y python3 netcat-openbsd

image_dir=$(grep -E '^image_dir=' master_config.txt | cut -d= -f2- | tr -d '\r')
port=$(grep -E '^port=' master_config.txt | cut -d= -f2- | tr -d '\r')

# Open the port only if the VM's own firewall is turned on (ufw is off by default on Ubuntu).
if command -v ufw >/dev/null 2>&1 && $SUDO ufw status | grep -q "Status: active"; then
    $SUDO ufw allow "${port}/tcp"
    echo "ufw: opened ${port}/tcp"
fi

count=$(find "$image_dir" -maxdepth 1 -type f \( -iname '*.png' -o -iname '*.jpg' -o -iname '*.jpeg' \) 2>/dev/null | wc -l)
echo
echo "Python:     $(python3 --version)"
echo "Images:     ${count} in ${image_dir}"
echo "Port:       ${port}"
echo "This VM's IP address(es), for master_host in each worker_config.txt: $(hostname -I)"
echo
echo "Start the master with:   python3 master.py"
