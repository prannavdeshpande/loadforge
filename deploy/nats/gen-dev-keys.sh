#!/usr/bin/env bash
# Creates a throwaway CA, a NATS server certificate and NKeys for local use
# with deploy/compose/docker-compose.nats-tls.yml, in .cache/nats (ignored by
# git). It refuses to overwrite existing keys. Needs openssl and Go.
#
# Production: issue the certificate from your own CA and keep each seed only
# on the host that uses it.
set -euo pipefail
umask 077

root=$(cd "$(dirname "$0")/../.." && pwd)
out=${1:-$root/.cache/nats}
if [ -e "$out" ]; then
  echo "$out already exists; remove it first to make new keys" >&2
  exit 1
fi
mkdir -p "$out"

openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 90 \
  -subj "/CN=LoadForge dev CA" -keyout "$out/ca.key" -out "$out/ca.crt" 2>/dev/null
openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes \
  -subj "/CN=loadforge-nats" -keyout "$out/server.key" -out "$out/server.csr" 2>/dev/null
printf 'subjectAltName=DNS:localhost,DNS:nats,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n' >"$out/server.ext"
openssl x509 -req -in "$out/server.csr" -CA "$out/ca.crt" -CAkey "$out/ca.key" -CAcreateserial \
  -days 90 -extfile "$out/server.ext" -out "$out/server.crt" 2>/dev/null
rm "$out/server.csr" "$out/server.ext"

cd "$root"
nk=$(mktemp -d)
trap 'rm -rf "$nk"' EXIT
go build -o "$nk/nk" github.com/nats-io/nkeys/nk # the version in go.mod
for who in controller w1 w2; do
  "$nk/nk" -gen user >"$out/$who.nk"
  pub=$("$nk/nk" -inkey "$out/$who.nk" -pubout)
  echo "LF_NATS_$(echo "$who" | tr '[:lower:]' '[:upper:]')_NKEY=$pub" >>"$out/nats.env"
done
echo "wrote $out"
