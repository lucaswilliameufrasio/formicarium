#!/usr/bin/env sh
# Build the Bevy/WASM client and generate the browser bindings into web/pkg.
set -eu
cd "$(dirname "$0")/../../.."
mise x -- cargo build --release -p client --target wasm32-unknown-unknown --locked "$@"
wasm-bindgen --target web --out-dir crates/client/web/pkg \
  target/wasm32-unknown-unknown/release/client.wasm
echo "Built crates/client/web/pkg; serve with: python3 crates/client/web/serve.py"
