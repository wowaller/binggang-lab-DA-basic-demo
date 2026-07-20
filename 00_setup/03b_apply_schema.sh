#!/usr/bin/env bash
# ============================================================================
# 阶段 2 — 应用 MySQL schema（须从 VPC 可达 MySQL 私网的主机运行）
# 凭据从 Secret Manager 读取。
# ============================================================================
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "${SCRIPT_DIR}/../config.env"

DB_USER="$(get_secret "${DB_USER_SECRET}")"
DB_PASS="$(get_secret "${DB_PASSWORD_SECRET}")"

echo ">>> 应用 schema 到 ${MYSQL_HOST}:${MYSQL_PORT} ..."
MYSQL_PWD="${DB_PASS}" mysql \
  --host="${MYSQL_HOST}" --port="${MYSQL_PORT}" --user="${DB_USER}" \
  < "${SCRIPT_DIR}/03_mysql_schema.sql"

echo ">>> 完成。核对表："
MYSQL_PWD="${DB_PASS}" mysql \
  --host="${MYSQL_HOST}" --port="${MYSQL_PORT}" --user="${DB_USER}" \
  -e "USE ${MYSQL_DB}; SHOW TABLES; DESCRIBE note_interactions;"
