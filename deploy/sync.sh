#!/usr/bin/env bash
# Runs on your machine (Git Bash on Windows): push main to GitHub, wait for the
# GitHub Actions Linux build, then download the prebuilt binaries on the VM and restart.
#   bash deploy/sync.sh
# Override the defaults with: VM=other-name ZONE=us-east1-b bash deploy/sync.sh
# Skip waiting for GitHub Actions (redeploy existing latest release): SKIP_BUILD_WAIT=1 bash deploy/sync.sh
set -euo pipefail
VM="${VM:-hl-tracker}"
ZONE="${ZONE:-us-central1-a}"
REPO="${REPO:-moruarty/hl-wallet-tracker}"
RELEASE_BASE="https://github.com/${REPO}/releases/download/latest"

if [ -n "$(git status --porcelain)" ]; then
  echo "You have uncommitted changes, and only committed code gets deployed:" >&2
  git status --short >&2
  echo "Commit them first, then run this again." >&2
  exit 1
fi

git push origin main

SHA="$(git rev-parse HEAD)"
if [ "${SKIP_BUILD_WAIT:-0}" != "1" ]; then
  if ! command -v gh >/dev/null 2>&1; then
    echo "GitHub CLI (gh) is required to wait for the Linux build. Install gh or wait for GitHub Actions and run with SKIP_BUILD_WAIT=1." >&2
    exit 1
  fi
  echo "Waiting for GitHub Actions build of ${SHA:0:7}..."
  RUN_ID=""
  for _ in $(seq 1 30); do
    RUN_ID="$(gh run list --repo "$REPO" --workflow build.yml --commit "$SHA" --limit 1 --json databaseId --jq '.[0].databaseId // empty' 2>/dev/null || true)"
    if [ -n "$RUN_ID" ]; then
      break
    fi
    sleep 2
  done
  if [ -z "$RUN_ID" ]; then
    echo "Could not find a GitHub Actions build run for commit ${SHA}. Check https://github.com/${REPO}/actions" >&2
    exit 1
  fi
  gh run watch "$RUN_ID" --repo "$REPO" --exit-status
fi

# Kept on one line so it survives being passed through gcloud and PuTTY on Windows.
gcloud compute ssh "$VM" --zone "$ZONE" --command "cd /opt/hl-wallet-tracker && sudo -u hltracker git pull --ff-only && sudo -u hltracker mkdir -p /opt/hl-wallet-tracker/bin && sudo -u hltracker curl -fsSL ${RELEASE_BASE}/hl-tracker -o /opt/hl-wallet-tracker/bin/hl-tracker.new && sudo -u hltracker curl -fsSL ${RELEASE_BASE}/hl-tracker-monitor -o /opt/hl-wallet-tracker/bin/hl-tracker-monitor.new && sudo -u hltracker chmod 755 /opt/hl-wallet-tracker/bin/hl-tracker.new /opt/hl-wallet-tracker/bin/hl-tracker-monitor.new && sudo -u hltracker mv -f /opt/hl-wallet-tracker/bin/hl-tracker.new /opt/hl-wallet-tracker/bin/hl-tracker && sudo -u hltracker mv -f /opt/hl-wallet-tracker/bin/hl-tracker-monitor.new /opt/hl-wallet-tracker/bin/hl-tracker-monitor && sudo cp deploy/hl-tracker.service deploy/hl-tracker-monitor.service deploy/hl-tracker-monitor.timer /etc/systemd/system/ && sudo systemctl daemon-reload && sudo systemctl enable --now hl-tracker-monitor.timer && sudo systemctl restart hl-tracker && sleep 5 && sudo systemctl is-active hl-tracker || { sudo journalctl -u hl-tracker -n 30 --no-pager; exit 1; }"
