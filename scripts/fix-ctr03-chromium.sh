#!/usr/bin/env bash
# P1.5: Diagnostic & Fix Script for Headless Chromium (html_to_image) on CTR-03 VM
set -euo pipefail

echo "=== [1/5] Cleaning up zombie Chrome/Chromium processes ==="
pkill -9 -f "chrome|chromium|headless_shell|playwright" || true

echo "=== [2/5] Checking /dev/shm size (must be >= 512M for Chromium) ==="
df -h /dev/shm || true
SHM_MB=$(df -m /dev/shm | awk 'NR==2 {print $2}')
if [ "${SHM_MB:-0}" -lt 256 ]; then
  echo "WARNING: /dev/shm is small (${SHM_MB}MB). Always pass --disable-dev-shm-usage to Chromium!"
fi

echo "=== [3/5] Installing required OS shared libraries for Headless Chromium ==="
if command -v apt-get >/dev/null 2>&1; then
  sudo apt-get update -qq
  sudo apt-get install -y --no-install-recommends \
    libnss3 libnspr4 libatk1.0-0 libatk-bridge2.0-0 libcups2 libdrm2 \
    libdbus-1-3 libxkbcommon0 libxcomposite1 libxdamage1 libxfixes3 \
    libxrandr2 libgbm1 libasound2t64 libpango-1.0-0 libcairo2 \
    fonts-noto-color-emoji fonts-liberation || \
  sudo apt-get install -y --no-install-recommends \
    libnss3 libnspr4 libatk1.0-0 libatk-bridge2.0-0 libcups2 libdrm2 \
    libdbus-1-3 libxkbcommon0 libxcomposite1 libxdamage1 libxfixes3 \
    libxrandr2 libgbm1 libasound2 libpango-1.0-0 libcairo2 \
    fonts-noto-color-emoji fonts-liberation
fi

echo "=== [4/5] Recommended Chromium launch flags for CTR-03 html_to_image ==="
cat << 'EOF'
CHROME_FLAGS = [
    "--headless=new",
    "--no-sandbox",
    "--disable-setuid-sandbox",
    "--disable-dev-shm-usage",
    "--disable-gpu",
    "--disable-software-rasterizer",
    "--no-zygote",
    "--single-process",
]
EOF

echo "=== [5/5] Smoke-testing Chromium / Playwright / Puppeteer if present ==="
CHROME_BIN=$(command -v google-chrome || command -v chromium || command -v chromium-browser || true)
if [ -n "$CHROME_BIN" ]; then
  echo "Found Chrome binary: $CHROME_BIN"
  "$CHROME_BIN" --headless=new --no-sandbox --disable-dev-shm-usage --disable-gpu --dump-dom about:blank | head -n 5
  echo "Headless Chromium smoke test PASSED."
else
  echo "No system google-chrome/chromium binary in PATH (check Playwright/Puppeteer cache under ~/.cache/ms-playwright)."
fi
