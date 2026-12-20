#!/bin/sh
# Runs the package's tests against a real NATS server with JetStream, in
# Docker, with coverage: ./test.sh [binx test arguments]
#
# NATS 2.12 by default; another with NATS_VERSION=2.10 ./test.sh, and
# 2.10, 2.11 and 2.12, one after the other, with ./test.sh --all.
#
# The server listens on 127.0.0.1:54322.
set -eu
cd "$(dirname "$0")"

if [ "${1:-}" = "--all" ]; then
  shift
  for v in 2.10 2.11 2.12; do
    echo "== nats $v"
    NATS_VERSION=$v ./test.sh "$@" || exit 1
  done
  exit 0
fi

case "${NATS_VERSION:-2.12}" in
  2.10 | 2.11 | 2.12) image=nats:${NATS_VERSION:-2.12}-alpine ;;
  *) echo "test.sh: NATS 2.10, 2.11 or 2.12" >&2; exit 2 ;;
esac

name=binx-queue-nats-test
docker rm -fv "$name" >/dev/null 2>&1 || true
docker run -d --name "$name" -p 127.0.0.1:54322:4222 "$image" -js >/dev/null

# KEEP=1 leaves the server running afterwards, to run single test files.
if [ -z "${KEEP:-}" ]; then
  trap 'docker rm -fv "$name" >/dev/null 2>&1' EXIT
fi

# Ready when it says hello.
tries=0
until printf 'PING\r\n' | nc -w 2 127.0.0.1 54322 2>/dev/null | grep -q '^INFO'; do
  tries=$((tries + 1))
  if [ "$tries" -gt 60 ]; then
    echo "test.sh: NATS didn't start" >&2
    docker logs "$name" >&2
    exit 1
  fi
  sleep 1
done

binx test --coverage --min 100 --timeout 60 "$@"
