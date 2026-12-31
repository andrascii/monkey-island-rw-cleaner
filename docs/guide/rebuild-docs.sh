#!/usr/bin/env bash
# Пересобирает Doxygen-индекс (data/codebase.js) для инженерного Confluence-справочника репозитория.
# Запуск: ./docs/guide/rebuild-docs.sh [путь-к-репозиторию]
set -euo pipefail

GUIDE_DIR="$(cd "$(dirname "$0")" && pwd)"
REPO_DIR="${1:-$(cd "$GUIDE_DIR/../.." && pwd)}"

echo "==> Индексация кодовой базы $REPO_DIR ..."
python3 "$GUIDE_DIR/extract_codebase.py" "$REPO_DIR"
echo "Готово! Открой: $GUIDE_DIR/index.html"
