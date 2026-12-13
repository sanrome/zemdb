#!/bin/sh
# Builds the package into dist/ (README.md): the crate of the module of the Worker, in release for
# wasm32, bound with wasm-bindgen (`zemdb.js` and `zemdb_bg.wasm`), and the TypeScript with tsc.
# First it checks that the version of wasm-bindgen is the same in the Cargo.lock of the package,
# in the one of the root and in the CLI, as the build of the browser harness does.
set -eu
cd "$(dirname "$0")"

lock_version() {
    awk '$0 == "name = \"wasm-bindgen\"" { getline; gsub(/version = |"/, ""); print }' "$1"
}
package=$(lock_version Cargo.lock)
root=$(lock_version ../../Cargo.lock)
cli=$(wasm-bindgen --version | cut -d ' ' -f 2)
if [ "$package" != "$root" ] || [ "$package" != "$cli" ]; then
    echo "wasm-bindgen differs: $package in the package, $root in the root, $cli in the CLI" >&2
    exit 1
fi

rm -rf dist
cargo build -p zemdb-js --release --target wasm32-unknown-unknown
wasm-bindgen --target web --out-name zemdb --out-dir dist \
    target/wasm32-unknown-unknown/release/zemdb_js.wasm
# The declarations of `zemdb.js` are in dist/, which `rootDirs` joins to src/.
npx tsc
