#!/usr/bin/env bash
# Copyright (c) 2026 Tencent Inc.
# SPDX-License-Identifier: Apache-2.0
# Verify the Hybrid JuiceFS mount, cubestord readiness, and an end-to-end volume.

set -euo pipefail
PREFIX="${CUBE_INSTALL_PREFIX:-/usr/local/services/cubetoolbox}"
ENV_FILE="${PREFIX}/.one-click.env"

log() { printf '[cube-hybrid-check] %s\n' "$*"; }
die() { printf '[cube-hybrid-check] ERROR: %s\n' "$*" >&2; exit 1; }
[[ "$(id -u)" -eq 0 ]] || die "run as root"
[[ -f "${ENV_FILE}" ]] || die "missing ${ENV_FILE}"
set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a

local_dir="${CUBE_HYBRID_LOCAL_DIR:-/data/cubelet/storage/hybrid/local}"
remote_dir="${CUBE_HYBRID_REMOTE_DIR:-/data/cubelet/storage/hybrid/remote}"
frontend="${CUBE_HYBRID_FRONTEND:-nbd}"
control_socket="${CUBE_HYBRID_CONTROL_SOCKET:-/run/cubestord.ctl}"
cubestorcli="${CUBE_HYBRID_CUBESTORCLI_PATH:-/usr/local/bin/cubestorcli}"
# cubestord and cubestorcli share this config: it supplies the frontend,
# endpoint, and both directories, so each command below only names the
# operation and object.
cubestor_conf="${CUBE_HYBRID_CONFIG_PATH:-${PREFIX}/Cubelet/config/cubestor.conf}"
[[ -f "${cubestor_conf}" ]] || die "missing cubestor config ${cubestor_conf}"
name=".cube-hybrid-check-$$"
device=""

cli() { "${cubestorcli}" -c "${cubestor_conf}" "$@"; }

cleanup() {
  set +e
  [[ -n "${device}" ]] && cli detach --device "${device}" >/dev/null 2>&1
  cli delete --name "${name}" >/dev/null 2>&1
}
trap cleanup EXIT

[[ "${ONE_CLICK_ENABLE_HYBRID:-0}" == "1" ]] \
  || die "ONE_CLICK_ENABLE_HYBRID is not enabled"
systemctl is-active --quiet cube-sandbox-hybrid.service \
  || die "cube-sandbox-hybrid.service is not active"
findmnt -rn -T "${remote_dir}" -o FSTYPE | grep -qx 'fuse.juicefs' \
  || die "${remote_dir} is not a JuiceFS mount"
[[ "$(findmnt -rn -T "${local_dir}" -o FSTYPE)" == "xfs" ]] \
  || die "${local_dir} is not backed by XFS"
if [[ "${control_socket}" == /* ]]; then
  [[ -S "${control_socket}" ]] || die "missing cubestord control socket ${control_socket}"
else
  ctl_host="${control_socket%:*}"
  ctl_port="${control_socket##*:}"
  (exec 3<>"/dev/tcp/${ctl_host}/${ctl_port}") >/dev/null 2>&1 \
    || die "cubestord control endpoint ${control_socket} is unreachable"
fi
[[ -x "${cubestorcli}" ]] || die "cubestorcli is not executable: ${cubestorcli}"

cli create --size 4M --name "${name}" >/dev/null
out="$(cli attach --name "${name}")"
device="$(awk '/^device / {print $2}' <<<"${out}")"
[[ -n "${device}" && -b "${device}" ]] || die "cubestorcli returned no block device: ${out}"
printf 'cube-hybrid-ok\n' | dd of="${device}" bs=4K conv=fsync,notrunc status=none
readback="$(dd if="${device}" bs=15 count=1 status=none)"
[[ "${readback}" == "cube-hybrid-ok" ]] || die "Hybrid (${frontend}) read/write verification failed"
cli flush --device "${device}" >/dev/null
cli detach --device "${device}" >/dev/null
device=""
cli check --name "${name}" >/dev/null \
  || log "local data is dirty as expected before a publish/sync operation"

log "JuiceFS mount:    ${remote_dir}"
log "XFS local:        ${local_dir}"
log "cubestor frontend:${frontend}"
log "cubestor control: ${control_socket}"
log "cubestor config:  ${cubestor_conf}"
log "end-to-end ${frontend} create/write/read/flush/detach passed"
