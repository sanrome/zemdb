#!/bin/sh
# The client on a full disk: none of its files grows past 4 MB (8192 blocks of 512 bytes).
trap '' XFSZ
ulimit -f 8192
exec "$(dirname "$0")/../../target/debug/client"
