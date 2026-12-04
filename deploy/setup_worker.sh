#!/usr/bin/env bash
# One-time setup for a WORKER VM (Ubuntu Server 22.04/24.04 or Debian 12).
# Run from the folder that holds worker.py:   bash setup_worker.sh
# Installs Tesseract and a virtual environment with Pillow + pytesseract
# (recent Ubuntu/Debian refuse a system-wide pip install).
set -euo pipefail
cd "$(dirname "$0")"

# Root logins (common on containers and course servers) often have no sudo installed.
SUDO=""
if [ "$(id -u)" -ne 0 ]; then SUDO="sudo"; fi
# No interactive prompts from apt (e.g. Ubuntu's "restart services?" dialog).
APT="$SUDO env DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=a apt-get"

$APT update
$APT install -y python3 python3-venv tesseract-ocr tesseract-ocr-eng netcat-openbsd

python3 -m venv .venv
.venv/bin/pip install --upgrade pip
.venv/bin/pip install pillow pytesseract

host=$(grep -E '^master_host=' worker_config.txt | cut -d= -f2- | tr -d '\r')
port=$(grep -E '^master_port=' worker_config.txt | cut -d= -f2- | tr -d '\r')
n=$(grep -E '^n_workers=' worker_config.txt | cut -d= -f2- | tr -d '\r')

echo
echo "Tesseract:  $(tesseract --version 2>&1 | head -n 1)"
echo "CPUs:       $(nproc)   (n_workers in worker_config.txt is ${n})"
echo "Master:     ${host}:${port}"
if nc -z -w 3 "$host" "$port" 2>/dev/null; then
    echo "            reachable"
else
    echo "            not reachable right now (fine if the master isn't started yet;"
    echo "            otherwise check master_host and the master's firewall)"
fi
echo
echo "Start this worker node with:   .venv/bin/python worker.py"
