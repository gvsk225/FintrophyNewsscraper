#!/usr/bin/env bash
set -euo pipefail

APP_DIR="/opt/FintrophyNewsscraper"

echo "=== [1/4] Ensuring 2 GB swapfile ==="
if [ "$(swapon --show | wc -l)" -eq 0 ]; then
  sudo fallocate -l 2G /swapfile
  sudo chmod 600 /swapfile
  sudo mkswap /swapfile
  sudo swapon /swapfile
  echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
fi

echo "=== [2/4] Installing uv ==="
if ! command -v uv >/dev/null 2>&1; then
  curl -LsSf https://astral.sh/uv/install.sh | sh
fi
export PATH="$HOME/.local/bin:$PATH"

echo "=== [3/4] Syncing dependencies with uv ==="
cd "$APP_DIR"
uv python install 3.12
uv sync --python 3.12

echo "=== [4/4] Enabling 24/7 systemd service ==="
sudo cp "$APP_DIR/deploy/fintropy-news.service" /etc/systemd/system/fintropy-news.service
sudo systemctl daemon-reload
sudo systemctl enable --now fintropy-news.service
sudo systemctl status fintropy-news.service --no-pager -l
