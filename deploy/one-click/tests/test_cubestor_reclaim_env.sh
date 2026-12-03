#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Tencent. All rights reserved.
#
# Verifies that the reclaim knobs live in one-click's env rather than in the
# cubestord defaults.
#
# cubestor-mount.sh regenerates cubestor.conf from .one-click.env on every
# service start, so CUBE_CUBESTOR_RECLAIM* reach cubestord without touching its
# code. This test drives write_cubestor_conf in isolation and asserts:
#   - unset env emits no reclaim keys (cubestord's own default applies),
#   - set env is written verbatim into the [backend] section,
#   - the keys stay inside [backend] and do not leak into [cli].
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ONE_CLICK_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
MOUNT_SH="${ONE_CLICK_DIR}/scripts/systemd/cubestor-mount.sh"

fail() { echo "FAIL: $*" >&2; exit 1; }

log() { :; }
die() { echo "die: $*" >&2; exit 1; }

TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

conf_src="$(sed -n '/^write_cubestor_conf() {/,/^}/p' "${MOUNT_SH}")"
[[ -n "${conf_src}" ]] || fail "write_cubestor_conf not found in ${MOUNT_SH}"
eval "${conf_src}"

# Variables mount.sh derives before it calls write_cubestor_conf.
setup() {
  export CUBE_CUBESTOR_LOCAL_DIR="${TMP_DIR}/local"
  export CUBE_CUBESTOR_REMOTE_DIR="${TMP_DIR}/remote"
  export CUBE_CUBESTOR_CONTROL_SOCKET=/run/cubestord.ctl
  CUBESTOR_CONF="${TMP_DIR}/cubestor.conf"
  LOCAL_DIR="${CUBE_CUBESTOR_LOCAL_DIR}"
  MOUNT_PATH="${CUBE_CUBESTOR_REMOTE_DIR}"
  CONTROL_SOCKET="${CUBE_CUBESTOR_CONTROL_SOCKET}"
  # Top-level constant in mount.sh; the generated conf's log-file line reads it.
  CUBESTOR_LOG_FILE=/data/log/cubestor/cubestord.log
  FRONTEND_TYPE=nvme
  NVME_PORT=4420
  NVME_IO_QUEUES=4
  unset CUBE_CUBESTOR_RECLAIM CUBE_CUBESTOR_RECLAIM_LOW CUBE_CUBESTOR_RECLAIM_HIGH \
    CUBE_CUBESTOR_RECLAIM_INTERVAL CUBE_CUBESTOR_SYNC_IOPS CUBE_CUBESTOR_SYNC_BANDWIDTH
  write_cubestor_conf >/dev/null
}

backend_section() {
  sed -n '/^\[backend\]/,/^\[/p' "${CUBESTOR_CONF}"
}

echo "== unset env leaves cubestord's own defaults in charge"
setup
backend_section | grep -q '^reclaim' \
  && fail "reclaim keys must not be emitted when the env is unset"
grep -q '^local-dir' "${CUBESTOR_CONF}" || fail "[backend] local-dir missing"

echo "== env values are written verbatim"
setup
export CUBE_CUBESTOR_RECLAIM=2
export CUBE_CUBESTOR_RECLAIM_LOW=10240
export CUBE_CUBESTOR_RECLAIM_HIGH=51200
export CUBE_CUBESTOR_RECLAIM_INTERVAL=60
write_cubestor_conf >/dev/null
backend_section > "${TMP_DIR}/backend.txt"
grep -qx 'reclaim = 2' "${TMP_DIR}/backend.txt" || fail "reclaim not written"
grep -qx 'reclaim-low = 10240' "${TMP_DIR}/backend.txt" || fail "reclaim-low not written"
grep -qx 'reclaim-high = 51200' "${TMP_DIR}/backend.txt" || fail "reclaim-high not written"
grep -qx 'reclaim-interval = 60' "${TMP_DIR}/backend.txt" || fail "reclaim-interval not written"

echo "== reclaim keys stay inside [backend]"
# They must land before [cli]; otherwise cubestord would parse them under the
# CLI section and silently ignore them.
awk '
  /^\[backend\]/ { be = NR }
  /^\[cli\]/     { cli = NR }
  /^reclaim/     { seen = NR }
  END {
    if (!seen) exit 0
    if (cli && seen > cli) exit 1
    if (be && seen < be) exit 1
  }
' "${CUBESTOR_CONF}" || fail "reclaim keys leaked outside [backend]"

echo "== [cli] section still emitted separately"
setup
export CUBE_CUBESTOR_SYNC_IOPS=5000
write_cubestor_conf >/dev/null
grep -qx 'sync-iops = 5000' "${CUBESTOR_CONF}" || fail "[cli] sync-iops missing"
grep -q '^\[cli\]' "${CUBESTOR_CONF}" || fail "[cli] section missing"

echo "== regenerated file is what cubestord reads"
setup
export CUBE_CUBESTOR_RECLAIM=2
write_cubestor_conf >/dev/null
[[ -f "${CUBESTOR_CONF}" ]] || fail "cubestor.conf not written"
grep -q 'Shared by cubestord and cubestorcli' "${CUBESTOR_CONF}" \
  || fail "generated header missing"

echo
echo "cubestor reclaim env wiring tests: OK"
