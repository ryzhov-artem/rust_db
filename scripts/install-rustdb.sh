#!/usr/bin/env bash
set -euo pipefail

REPO_URL="${RUSTDB_REPO_URL:-https://github.com/ryzhov-artem/rust_db.git}"

if ! command -v cargo >/dev/null 2>&1; then
  echo "Rust/Cargo is required. Install rustup first: https://rustup.rs"
  exit 1
fi

cargo install --git "$REPO_URL" rustdb-server --locked --force

echo
echo "RustDB installed successfully"
echo "Repository: https://github.com/ryzhov-artem/rust_db"
echo "Website:    https://www.ryzhov.website/"
echo
rustdb-server --version
echo
echo "Run: rustdb-server serve --host 127.0.0.1 --port 8002 --compat aws-sdk"
