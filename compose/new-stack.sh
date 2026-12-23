#!/usr/bin/env bash
# Makes the directory one stack of compose.yml runs from: tls/, bundles/ and
# stuck/, and stack.env with a random token for the core, the sinks and an
# operator and the two keys that seal secrets. The certificates are made when the stack
# starts. Refuses a directory that already has a stack.env.
# Usage: compose/new-stack.sh DIRECTORY
set -euo pipefail
[[ $# == 1 && -n "$1" ]] || { echo 'Usage: compose/new-stack.sh DIRECTORY' >&2; exit 2; }
mkdir -p "$1"
directory=$(cd "$1" && pwd)
[[ ! -e "$directory/stack.env" ]] || { echo "$directory/stack.env is there already" >&2; exit 1; }
mkdir -p "$directory"/tls/{core,sinks,stuck-sink,connector} "$directory/bundles" "$directory/stuck"
token() { od -An -N32 -tx1 /dev/urandom | tr -d ' \n'; }
key() { head -c 32 /dev/urandom | base64 | tr -d '\n'; }
(
  umask 077
  cat > "$directory/stack.env" <<ENV
STACK_DIR=$directory
CORE_TOKEN=$(token)
SINKS_TOKEN=$(token)
OPERATOR_TOKEN=$(token)
INTEGRATION_SECRET_KEY=$(key)
SINK_SECRET_KEY=$(key)
ENV
)
echo "$directory/stack.env"
