#!/usr/bin/env bash
set -euo pipefail

REPO_URL="${RUSTDB_REPO_URL:-https://github.com/ryzhov-artem/rust_db.git}"
INSTALL_DIR="${RUSTDB_INSTALL_DIR:-$HOME/.local/share/rustdb}"
BIN_DIR="${RUSTDB_BIN_DIR:-$HOME/.local/bin}"

mkdir -p "$INSTALL_DIR" "$BIN_DIR"

if ! command -v git >/dev/null 2>&1; then
  echo "Git is required to clone RustDB."
  exit 1
fi

if ! command -v cargo >/dev/null 2>&1; then
  echo "Rust/Cargo is required. Install rustup first: https://rustup.rs"
  exit 1
fi

if [ ! -d "$INSTALL_DIR/.git" ]; then
  git clone "$REPO_URL" "$INSTALL_DIR"
else
  git -C "$INSTALL_DIR" pull --ff-only
fi

cd "$INSTALL_DIR/rustdb"
cargo build --release -p rustdb-server

cp target/release/rustdb-server "$BIN_DIR/rustdb-server"

echo
echo "RustDB installed successfully"
echo "Repository: https://github.com/ryzhov-artem/rust_db"
echo "Website:    https://www.ryzhov.website/"
echo
"$BIN_DIR/rustdb-server" --version
echo
echo "Installed: $BIN_DIR/rustdb-server"
echo "Run:       rustdb-server serve --host 127.0.0.1 --port 8002"
