#!/bin/sh
# Runs as root in the certificates service of compose.yml. Makes a throwaway
# authority and, signed by it, a certificate and key for each of core, sinks,
# stuck-sink and connector, valid two days and for the service's name and
# localhost: /tls/ca.pem, and /tls/<service>/cert.pem, key.pem and ca.pem. The
# authority's key is not kept. Certificates that are there already stay. The
# keys, the data volumes, /bundles and /stuck are given to the user the images
# run as.
set -eu
umask 077
user=65532:65532
if [ ! -e /tls/ca.pem ]; then
  work=$(mktemp -d)
  openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 2 \
    -subj "/CN=pipestream stack authority" -addext basicConstraints=critical,CA:TRUE \
    -addext keyUsage=critical,keyCertSign -keyout "$work/ca.key" -out "$work/ca.pem"
  for service in core sinks stuck-sink connector; do
    mkdir -p "/tls/$service"
    openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -noenc -days 2 \
      -CA "$work/ca.pem" -CAkey "$work/ca.key" -subj "/CN=$service" \
      -addext basicConstraints=critical,CA:FALSE -addext "subjectAltName=DNS:$service,DNS:localhost" \
      -keyout "/tls/$service/key.pem" -out "/tls/$service/cert.pem"
    cp "$work/ca.pem" "/tls/$service/ca.pem"
    chmod 444 "/tls/$service/cert.pem" "/tls/$service/ca.pem"
    chmod 400 "/tls/$service/key.pem"
    chmod 555 "/tls/$service"
    chown "$user" "/tls/$service/key.pem"
  done
  cp "$work/ca.pem" /tls/ca.pem
  chmod 444 /tls/ca.pem
  chmod 755 /tls
  rm -rf "$work"
fi
chown "$user" /data/core /data/sinks /bundles /stuck
