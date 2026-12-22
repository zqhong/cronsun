#!/bin/sh
set -e

ROOT_DIR=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT_DIR"

# Output directory
out="dist"
echo "Building files to ./$out"

# Create required directories
mkdir -p "$out/conf"

# Build Go binaries in parallel for faster build times
ldflags="-s -w"
pids=""

go build -ldflags "$ldflags" -o "$out/cronnode" ./bin/node &
pids="$pids $!"
go build -ldflags "$ldflags" -o "$out/cronweb" ./bin/web &
pids="$pids $!"
go build -ldflags "$ldflags" -o "$out/csctl" ./bin/csctl &
pids="$pids $!"

status=0
for pid in $pids; do
  if ! wait "$pid"; then
    status=1
  fi
done

if [ "$status" -ne 0 ]; then
  echo "Build failed." >&2
  exit 1
fi

# Copy .json.sample files to dist/conf directory
for source in conf/files/*.json.sample; do
  cp -f "$source" "$out/conf/$(basename "$source" .sample)"
done

echo "Build success."
