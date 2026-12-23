#!/usr/bin/env sh
# Instalador 1-linha do Neural-SGBD (Linux x86_64 e macOS Apple Silicon).
# Uso:
#   curl -fsSL https://raw.githubusercontent.com/ailake-io/neural-sgbd/main/scripts/install.sh | sh
#   NSDB_VERSION=v0.3.0 NSDB_INSTALL_DIR=/usr/local/bin sh scripts/install.sh

set -eu

REPO="${NSDB_REPO:-ailake-io/neural-sgbd}"
VERSION="${NSDB_VERSION:-latest}"
INSTALL_DIR="${NSDB_INSTALL_DIR:-$HOME/.local/bin}"

OS="$(uname -s)"
ARCH="$(uname -m)"

case "$OS:$ARCH" in
  Linux:x86_64|Linux:amd64)
    # Prefere o binário musl 100% estático; faz fallback para glibc se indisponível.
    ASSET_PRIMARY="nsdb-linux-x86_64-static"
    ASSET_FALLBACK="nsdb-linux-x86_64"
    ;;
  Darwin:arm64|Darwin:aarch64)
    ASSET_PRIMARY="nsdb-macos-arm64"
    ASSET_FALLBACK=""
    ;;
  Darwin:x86_64)
    ASSET_PRIMARY="nsdb-macos-x86_64"
    ASSET_FALLBACK=""
    ;;
  *)
    echo "Plataforma $OS/$ARCH sem binário pré-compilado." >&2
    echo "Compile localmente com: cargo install --git https://github.com/$REPO.git" >&2
    exit 1
    ;;
esac

if [ "$VERSION" = "latest" ]; then
  BASE_URL="https://github.com/$REPO/releases/latest/download"
else
  BASE_URL="https://github.com/$REPO/releases/download/$VERSION"
fi

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

download() {
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL "$1" -o "$2"
  elif command -v wget >/dev/null 2>&1; then
    wget -qO "$2" "$1"
  else
    echo "Erro: curl ou wget necessário." >&2
    exit 1
  fi
}

ASSET="$ASSET_PRIMARY"
if ! download "$BASE_URL/$ASSET" "$TMP_DIR/$ASSET" 2>/dev/null; then
  if [ -n "$ASSET_FALLBACK" ]; then
    ASSET="$ASSET_FALLBACK"
    download "$BASE_URL/$ASSET" "$TMP_DIR/$ASSET"
  else
    echo "Erro ao baixar $BASE_URL/$ASSET" >&2
    exit 1
  fi
fi

# Verifica SHA-256 quando o arquivo .sha256 estiver disponível na release.
if download "$BASE_URL/$ASSET.sha256" "$TMP_DIR/$ASSET.sha256" 2>/dev/null; then
  (
    cd "$TMP_DIR"
    if command -v sha256sum >/dev/null 2>&1; then
      sha256sum -c "$ASSET.sha256"
    elif command -v shasum >/dev/null 2>&1; then
      shasum -a 256 -c "$ASSET.sha256"
    fi
  )
fi

mkdir -p "$INSTALL_DIR"
chmod +x "$TMP_DIR/$ASSET"
mv "$TMP_DIR/$ASSET" "$INSTALL_DIR/nsdb"

if [ "$OS" = "Darwin" ] && command -v xattr >/dev/null 2>&1; then
  xattr -d com.apple.quarantine "$INSTALL_DIR/nsdb" 2>/dev/null || true
fi

echo "Neural-SGBD instalado em: $INSTALL_DIR/nsdb"
"$INSTALL_DIR/nsdb" --version || true

case ":$PATH:" in
  *":$INSTALL_DIR:"*) ;;
  *)
    echo ""
    echo "Adicione ao seu PATH:"
    echo "  export PATH=\"$INSTALL_DIR:\$PATH\""
    ;;
esac
