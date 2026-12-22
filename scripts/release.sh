#!/bin/sh
set -e

ROOT_DIR=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT_DIR"

# 默认版本号
version="v0.4.1"
if [ "$#" -gt 0 ]; then
  version="$1"
fi

# 仅构建线上需要的 linux/amd64
export GOOS=linux GOARCH=amd64
GOAMD64="${GOAMD64:-v3}"
export GOAMD64

# 检查 7zz 是否可用
if ! command -v 7zz >/dev/null 2>&1; then
  echo "Error: 7zz not found. Please install 7zip or use another compression tool."
  exit 1
fi

echo "Building for $GOOS-$GOARCH (GOAMD64=$GOAMD64)..."
echo "提示：GOAMD64=$GOAMD64 需要目标 CPU 支持对应指令集，可使用 make release GOAMD64=v2 覆盖"

# 执行构建脚本，产物输出到 dist/
sh "$ROOT_DIR/scripts/build.sh"

# 在 dist/ 下准备打包目录
stage_name="cronsun-$version"
stage_dir="dist/$stage_name"
rm -rf "$stage_dir"
mkdir -p "$stage_dir"
mv dist/conf dist/cronnode dist/cronweb dist/csctl "$stage_dir/"

# 压缩打包到 dist/
zip_name="cronsun-$version-$GOOS-$GOARCH.zip"
rm -f "dist/$zip_name"
(cd dist && 7zz a "$zip_name" "$stage_name")

# 清理临时打包目录
rm -rf "$stage_dir"

echo "Build for $GOOS-$GOARCH completed: dist/$zip_name"
