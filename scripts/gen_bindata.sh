#!/bin/sh
set -e

ROOT_DIR=$(cd "$(dirname "$0")/.." && pwd)

if command -v yarn >/dev/null 2>&1; then
  YARN=yarn
elif command -v corepack >/dev/null 2>&1; then
  YARN="corepack yarn"
else
  echo "Error: yarn or corepack not found. Please install yarn first." >&2
  exit 1
fi

cd "$ROOT_DIR/web/ui"
$YARN run build

VER=$(git -C "$ROOT_DIR" rev-parse --short HEAD)
sed -E "s/(build\.js\?v=).{7}/\1${VER}/g" "$ROOT_DIR/web/ui/index.html" > "$ROOT_DIR/web/ui/index.html.tmp"
mv "$ROOT_DIR/web/ui/index.html.tmp" "$ROOT_DIR/web/ui/index.html"
cp -f "$ROOT_DIR/web/ui/index.html" "$ROOT_DIR/web/ui/dist/index.html"

cd "$ROOT_DIR/web"
go-bindata -pkg "web" -prefix "ui/dist/" -o static_assets.go ./ui/dist/
