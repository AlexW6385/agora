#!/usr/bin/env sh
set -eu

ROOT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)"
cd "$ROOT_DIR"

PATH="$HOME/go/bin:$PATH"
export PATH

rm -rf gen
mkdir -p gen

protoc \
  --go_out=. --go_opt=module=github.com/AlexW6385/agora \
  --go-grpc_out=. --go-grpc_opt=module=github.com/AlexW6385/agora \
  proto/exchange/v1/exchange.proto \
  proto/markets/v1/markets.proto \
  proto/stats/v1/stats.proto
