#!/bin/bash
set -e

DB_PATH="${DB_PATH:-$HOME/homeserver/nexgap/data/nexgap.db}"
TMP_DIR="/tmp/nexgap-backup"
DATE=$(date +"%Y-%m-%d")
BACKUP_FILE="$TMP_DIR/nexgap-$DATE.db.gz"
REMOTE_DIR="gdrive:nexgap-backups"

mkdir -p "$TMP_DIR"

# Safe snapshot SQLite WAL (never use plain cp!)
sqlite3 "$DB_PATH" ".backup '$TMP_DIR/nexgap-tmp.db'"
gzip -f -c "$TMP_DIR/nexgap-tmp.db" > "$BACKUP_FILE"

# Upload to Google Drive
rclone copy "$BACKUP_FILE" "$REMOTE_DIR" --log-level ERROR

# Clean local temp
rm -rf "$TMP_DIR"

# Keep last 14 days on Google Drive
rclone delete "$REMOTE_DIR" --min-age 14d --log-level ERROR
