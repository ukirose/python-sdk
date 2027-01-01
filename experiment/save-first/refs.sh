#!/bin/bash
# refs.sh [NAME...] : hands the values of refs.env to the next steps of the job. Stops when one of the named values is still to be filled in.
set -eu
values=$(grep -E '^[A-Z_]+=' refs.env)
for name in "$@"; do
  if grep -qE "^$name=(FILL_IN)?$" <<<"$values"; then echo "fill in $name in refs.env first" >&2; exit 1; fi
done
if grep -E '^[A-Z_]+_REF=' <<<"$values" | grep -vE '=([0-9a-f]{40}|FILL_IN)$' >&2; then echo "a full commit is needed, not a branch" >&2; exit 1; fi
echo "$values" | tee -a "${GITHUB_ENV:-/dev/null}"
