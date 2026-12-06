#!/usr/bin/env bash
# Copyright (c) 2026 Tencent Inc.
# SPDX-License-Identifier: Apache-2.0
# Enable or disable the node-local Cubestor JuiceFS + cubestord data plane.

set -euo pipefail
PREFIX="${CUBE_INSTALL_PREFIX:-/usr/local/services/cubetoolbox}"
ENV_FILE="${PREFIX}/.one-click.env"
CUBELET_CONFIG="${PREFIX}/Cubelet/config/config.toml"

log() { printf '[cubestor-mount] %s\n' "$*"; }
die() { printf '[cubestor-mount] ERROR: %s\n' "$*" >&2; exit 1; }
[[ "$(id -u)" -eq 0 ]] || die "run as root"
[[ -f "${ENV_FILE}" ]] || die "missing ${ENV_FILE}"
[[ -f "${CUBELET_CONFIG}" ]] || die "missing ${CUBELET_CONFIG}"
set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a

action="${1:-mount}"
case "${action}" in mount|unmount) ;; *) die "usage: $0 [mount|unmount]" ;; esac

local_dir="${CUBE_CUBESTOR_LOCAL_DIR:-/data/cubelet/storage/cubestor/local}"
share_dir="${CUBE_CUBESTOR_SHARE_DIR:-${CUBE_CUBESTOR_REMOTE_DIR:-/data/cubelet/storage/cubestor/share}}"
# Readiness is the cubestord control endpoint written into cubestor.conf
# (control-socket), not a data-plane socket. Cubelet reads the same value from
# that file, so config_path there is what actually matters.
socket_path="${CUBE_CUBESTOR_CONTROL_SOCKET:-/run/cubestor/cubestord.ctl}"
cubestorcli_path="${CUBE_CUBESTOR_CUBESTORCLI_PATH:-/usr/local/bin/cubestorcli}"
cubestor_conf="${CUBE_CUBESTOR_CONFIG_PATH:-${PREFIX}/Cubelet/config/cubestor.conf}"

patch_cubelet_cubestor() {
  local enabled="$1"
  python3 - "${CUBELET_CONFIG}" "${enabled}" "${cubestorcli_path}" \
    "${socket_path}" "${local_dir}" "${share_dir}" "${cubestor_conf}" <<'PY'
import pathlib
import re
import sys

path = pathlib.Path(sys.argv[1])
values = {
    "enable": sys.argv[2],
    "config_path": f'"{sys.argv[7]}"',
    "cubestorcli_path": f'"{sys.argv[3]}"',
    "socket_path": f'"{sys.argv[4]}"',
    "local_dir": f'"{sys.argv[5]}"',
    "shared_dir": f'"{sys.argv[6]}"',
}
header = '[plugins."io.cubelet.internal.v1.storage".cow.cubestor]'
lines = path.read_text(encoding="utf-8").splitlines()
try:
    start = next(i for i, line in enumerate(lines) if line.strip() == header)
except StopIteration:
    raise SystemExit(f"missing {header} in {path}")
end = next(
    (i for i in range(start + 1, len(lines)) if lines[i].lstrip().startswith("[")),
    len(lines),
)
section = [
    line for line in lines[start + 1:end]
    if not re.match(r"^\s*cubestor_path\s*=", line)
]
lines[start + 1:end] = section
end = start + 1 + len(section)
indent = "    "
seen = set()
for i in range(start + 1, end):
    match = re.match(r"^(\s*)([A-Za-z0-9_]+)\s*=", lines[i])
    if not match or match.group(2) not in values:
        continue
    key = match.group(2)
    lines[i] = f"{match.group(1)}{key} = {values[key]}"
    seen.add(key)
missing = [f"{indent}{key} = {value}" for key, value in values.items() if key not in seen]
if missing:
    # Insert before the blank lines that separate this table from the next one,
    # so the key reads as part of the cubestor block.
    insert_at = end
    while insert_at > start + 1 and not lines[insert_at - 1].strip():
        insert_at -= 1
    lines[insert_at:insert_at] = missing
path.write_text("\n".join(lines) + "\n", encoding="utf-8")
PY
}

command -v python3 >/dev/null 2>&1 || die "python3 is required"
if [[ "${action}" == "unmount" ]]; then
  patch_cubelet_cubestor false
  systemctl restart cube-sandbox-cubelet.service
  systemctl disable --now cube-sandbox-cubestor.service
  log "Cubestor storage is disabled"
  exit 0
fi

[[ "${ONE_CLICK_ENABLE_CUBESTOR:-0}" == "1" ]] \
  || die "set ONE_CLICK_ENABLE_CUBESTOR=1 in ${ENV_FILE}"
[[ -x "${cubestorcli_path}" ]] || die "cubestorcli is not executable: ${cubestorcli_path}"
mkdir -p "${local_dir}" "${share_dir}"
patch_cubelet_cubestor true
systemctl daemon-reload
systemctl enable cube-sandbox-cubestor.service
systemctl restart cube-sandbox-cubestor.service
systemctl is-active --quiet cube-sandbox-cubestor.service \
  || die "cube-sandbox-cubestor.service did not become active"
for _ in $(seq 1 50); do
  [[ -S "${socket_path}" ]] && break
  sleep 0.1
done
[[ -S "${socket_path}" ]] || die "Cubestor socket was not created: ${socket_path}"
systemctl restart cube-sandbox-cubelet.service
log "Cubestor storage is ready: local=${local_dir} share=${share_dir} socket=${socket_path}"
