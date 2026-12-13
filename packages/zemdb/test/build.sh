#!/bin/sh
# Builds the codec of the tests (codec/) for their page, bound with wasm-bindgen into www/codec.
# build.sh, which builds the package, checks the versions of wasm-bindgen.
set -eu
cd "$(dirname "$0")/.."
cargo build -p zemdb-js-test-codec --target wasm32-unknown-unknown
wasm-bindgen --target web --no-typescript --out-name zemdb_test_codec --out-dir test/www/codec \
    target/wasm32-unknown-unknown/debug/zemdb_js_test_codec.wasm
