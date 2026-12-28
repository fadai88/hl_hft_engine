#!/bin/sh
# Downloads Lighter's transaction signer (a native library built by Lighter
# from lighter-go, shipped in their Python SDK, Apache-2.0) into vendor/,
# pinned to one commit and checked against a known SHA-256. The binary is
# not in this repo: run this once after cloning. lighter_sign.py loads it.
#
# Usage: sh fetch_lighter_signer.sh
set -eu
COMMIT=b516d3be6bc129193d9fd9cd0e5f485d7373cafe   # lighter-python v1.3.3
FILE=lighter-signer-linux-amd64.so
SHA256=25ec4a5c64b63bf88b8144d8725cacebf7419eea209eaea8dedc40a60a4ba91c
DIR="$(dirname "$0")/vendor/lighter"

mkdir -p "$DIR"
curl -sSfL -o "$DIR/$FILE.part" \
    "https://raw.githubusercontent.com/elliottech/lighter-python/$COMMIT/lighter/signers/$FILE"
echo "$SHA256  $DIR/$FILE.part" | sha256sum -c --quiet || { rm -f "$DIR/$FILE.part"; echo "checksum mismatch: not installed" >&2; exit 1; }
mv "$DIR/$FILE.part" "$DIR/$FILE"
echo "installed $DIR/$FILE (lighter-python $COMMIT)"
