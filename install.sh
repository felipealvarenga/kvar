#!/bin/sh
set -eu

REPO="felipealvarenga/kvar"
VERSION="${KVAR_VERSION:-latest}"
RUN_CONNECT=0

for arg in "$@"; do
  case "$arg" in
    --connect) RUN_CONNECT=1 ;;
    -h|--help)
      echo "Usage: install.sh [--connect]"
      echo "Env:   KVAR_VERSION=v0.1.1  KVAR_INSTALL_DIR=~/.local/bin"
      exit 0
      ;;
    *)
      echo "kvar: unknown option: $arg" >&2
      exit 1
      ;;
  esac
done

if ! command -v curl >/dev/null 2>&1; then
  echo "kvar: curl is required to download releases" >&2
  exit 1
fi

OS=$(uname -s)
ARCH=$(uname -m)

case "$OS" in
  Linux)
    case "$ARCH" in
      x86_64|amd64) TARGET="x86_64-unknown-linux-musl" ;;
      aarch64|arm64) TARGET="aarch64-unknown-linux-musl" ;;
      *) echo "kvar: unsupported Linux architecture: $ARCH" >&2; exit 1 ;;
    esac
    ;;
  Darwin)
    case "$ARCH" in
      arm64|aarch64) TARGET="aarch64-apple-darwin" ;;
      x86_64) TARGET="x86_64-apple-darwin" ;;
      *) echo "kvar: unsupported macOS architecture: $ARCH" >&2; exit 1 ;;
    esac
    ;;
  *)
    echo "kvar: unsupported OS: $OS (build from source with 'cargo install --git https://github.com/${REPO}')" >&2
    exit 1
    ;;
esac

if [ "$VERSION" = "latest" ]; then
  EFFECTIVE_URL=$(curl -fsSLI -o /dev/null -w '%{url_effective}' "https://github.com/${REPO}/releases/latest")
  TAG=$(printf '%s' "$EFFECTIVE_URL" | sed -n 's#.*/releases/tag/\([^/?]*\).*#\1#p')
  if [ -z "$TAG" ]; then
    echo "kvar: no published release found yet (install from source with 'cargo install --git https://github.com/${REPO}')" >&2
    exit 1
  fi
else
  case "$VERSION" in
    v*) TAG="$VERSION" ;;
    *) TAG="v$VERSION" ;;
  esac
fi

ASSET="kvar-${TAG}-${TARGET}.tar.gz"
BASE_URL="https://github.com/${REPO}/releases/download/${TAG}"

TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

echo "Downloading kvar ${TAG} (${TARGET})..."
curl -fsSL -o "${TMP_DIR}/${ASSET}" "${BASE_URL}/${ASSET}"
curl -fsSL -o "${TMP_DIR}/SHA256SUMS.txt" "${BASE_URL}/SHA256SUMS.txt"

EXPECTED=$(awk -v asset="$ASSET" '$2 == asset { print $1 }' "${TMP_DIR}/SHA256SUMS.txt")
if [ -z "$EXPECTED" ]; then
  echo "kvar: checksum for ${ASSET} not found in SHA256SUMS.txt" >&2
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  ACTUAL=$(sha256sum "${TMP_DIR}/${ASSET}" | awk '{ print $1 }')
elif command -v shasum >/dev/null 2>&1; then
  ACTUAL=$(shasum -a 256 "${TMP_DIR}/${ASSET}" | awk '{ print $1 }')
else
  echo "kvar: neither sha256sum nor shasum found; cannot verify download" >&2
  exit 1
fi

if [ "$ACTUAL" != "$EXPECTED" ]; then
  echo "kvar: SHA-256 mismatch for ${ASSET}" >&2
  echo "  expected: $EXPECTED" >&2
  echo "  actual:   $ACTUAL" >&2
  exit 1
fi

tar -xzf "${TMP_DIR}/${ASSET}" -C "$TMP_DIR"

if [ -n "${KVAR_INSTALL_DIR:-}" ]; then
  INSTALL_DIR="$KVAR_INSTALL_DIR"
elif [ -w "/usr/local/bin" ]; then
  INSTALL_DIR="/usr/local/bin"
else
  INSTALL_DIR="${HOME}/.local/bin"
fi

mkdir -p "$INSTALL_DIR"
STAGE="${INSTALL_DIR}/.kvar.tmp.$$"
cp "${TMP_DIR}/kvar-${TAG}-${TARGET}/kvar" "$STAGE"
chmod 0755 "$STAGE"
mv -f "$STAGE" "${INSTALL_DIR}/kvar"

echo "Installed kvar ${TAG} to ${INSTALL_DIR}/kvar"

ON_PATH=0
case ":${PATH}:" in
  *":${INSTALL_DIR}:"*) ON_PATH=1 ;;
esac

if [ "$ON_PATH" -eq 0 ]; then
  echo ""
  echo "${INSTALL_DIR} is not on your PATH yet. Add it with:"
  echo "  export PATH=\"${INSTALL_DIR}:\$PATH\""
fi

if [ "$RUN_CONNECT" -eq 1 ]; then
  "${INSTALL_DIR}/kvar" connect
  "${INSTALL_DIR}/kvar" doctor
elif [ "$ON_PATH" -eq 1 ]; then
  echo "Next: run 'kvar connect' to wire your local coding harnesses."
else
  echo "Next: run '${INSTALL_DIR}/kvar connect' (or add ${INSTALL_DIR} to PATH first)."
fi
