#!/bin/bash
# build.sh [master] : daprd, placement and scheduler of the prototype and the cost program into bin/. With master also daprd-master.
# Both sides F and S are the one daprd.
set -eux
root=$GITHUB_WORKSPACE here=$PWD
export CGO_ENABLED=0
mkdir -p "$root/bin"
cd "$root/runtime-source"
go build -tags allcomponents -o "$root/bin/" ./cmd/daprd ./cmd/placement ./cmd/scheduler
git rev-parse HEAD > "$root/bin/built-from.txt"
cd "$here/cost"
go test .
go build -o "$root/bin/bench" .
if [ "${1:-}" = master ]; then
  cd "$root/master-source"
  go build -tags allcomponents -o "$root/bin/daprd-master" ./cmd/daprd
  git rev-parse HEAD >> "$root/bin/built-from.txt"
fi
