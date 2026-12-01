#!/usr/bin/env bash
# Copyright (c) 2026 Tencent Inc.
# SPDX-License-Identifier: Apache-2.0
# Mount Cubestor's shared JuiceFS volume and run the cubestord overlay server.

set -euo pipefail

JFS_IMAGE_INT_DEFAULT="cube-sandbox-int.tencentcloudcr.com/cube-sandbox/juicefs:ce-v1.4.1"
JFS_IMAGE_CN_DEFAULT="cube-sandbox-cn.tencentcloudcr.com/cube-sandbox/juicefs:ce-v1.4.1"
if [[ -n "${CUBE_CUBESTOR_JFS_IMAGE:-}" ]]; then
  JFS_IMAGE="${CUBE_CUBESTOR_JFS_IMAGE}"
elif [[ "${MIRROR:-}" == "cn" ]]; then
  JFS_IMAGE="${JFS_IMAGE_CN_DEFAULT}"
else
  JFS_IMAGE="${JFS_IMAGE_INT_DEFAULT}"
fi

CONTAINER_NAME="${CUBE_CUBESTOR_JFS_CONTAINER_NAME:-cube-sandbox-cubestor-jfs}"
MOUNT_PATH="${CUBE_CUBESTOR_REMOTE_DIR:-/data/cubelet/storage/cubestor/remote}"
LOCAL_DIR="${CUBE_CUBESTOR_LOCAL_DIR:-/data/cubelet/storage/cubestor/local}"
CACHE_DIR="${CUBE_CUBESTOR_CACHE_DIR:-/data/cubelet/cubestor-jfs-cache}"
CACHE_SIZE_MB="${CUBE_CUBESTOR_CACHE_SIZE_MB:-102400}"
# Cubestor publishes asynchronously itself. Shared-image fsync must wait for
# object storage before Cubelet reports the package ready.
EXTRA_OPTS="${CUBE_CUBESTOR_MOUNT_OPTS:---writeback=false}"
FRONTEND_TYPE="${CUBE_CUBESTOR_FRONTEND:-nbd}"
NVME_IO_QUEUES="${CUBE_CUBESTOR_NVME_IO_QUEUES:-4}"
CONTROL_SOCKET="${CUBE_CUBESTOR_CONTROL_SOCKET:-/run/cubestord.ctl}"
CUBESTORD_BIN="${CUBE_CUBESTOR_CUBESTORD_PATH:-/usr/local/bin/cubestord}"
CUBESTORCLI_BIN="${CUBE_CUBESTOR_CUBESTORCLI_PATH:-/usr/local/bin/cubestorcli}"
# Keep in sync with the pidfile key written by write_cubestor_conf: stop may run
# in a fresh shell and has no other way to find the daemon.
CUBESTORD_PIDFILE="/run/cubestord.pid"
# cubestord and cubestorcli share this file: it carries the frontend
# (nbd/nvme on loopback TCP), control-socket, local-dir and shared-dir, so
# Cubelet's CLI invocations only run generic top-level commands.
CUBESTOR_CONF="${CUBE_CUBESTOR_CONFIG_PATH:-/usr/local/services/cubetoolbox/Cubelet/config/cubestor.conf}"
READ_OPTS=""
[[ " ${EXTRA_OPTS} " == *" --prefetch"* ]] || READ_OPTS+=" --prefetch 16"
[[ " ${EXTRA_OPTS} " == *" --max-fuse-io"* ]] || READ_OPTS+=" --max-fuse-io 1M"
[[ " ${EXTRA_OPTS} " == *" --cache-large-write"* ]] || READ_OPTS+=" --cache-large-write"

log() { printf '[cubestor] %s\n' "$*"; }
die() { printf '[cubestor] ERROR: %s\n' "$*" >&2; exit 1; }

is_juicefs_mount() {
  findmnt -rn -T "${MOUNT_PATH}" -o FSTYPE 2>/dev/null | grep -qx 'fuse.juicefs'
}

ensure_shared_mountpoint() {
  if ! mountpoint -q "${MOUNT_PATH}"; then
    mount --bind "${MOUNT_PATH}" "${MOUNT_PATH}"
  fi
  mount --make-shared "${MOUNT_PATH}"
}

cleanup_nbd_devices() {
  local mode="${1:-all}" binding base version endpoint export plugin local_dir daemon_pid extra
  local kernel_pid device size failed=0
  [[ "${FRONTEND_TYPE}" == nbd && -x "${CUBESTORCLI_BIN}" && -f "${CUBESTOR_CONF}" ]] || return 0
  for binding in /run/cubestor/nbd/nbd*; do
    [[ -f "${binding}" && ! -L "${binding}" ]] || continue
    base="${binding##*/}"
    [[ "${base}" =~ ^nbd[0-9]+$ ]] || continue
    IFS='|' read -r version endpoint export plugin local_dir daemon_pid extra < "${binding}" || true
    [[ "${version}" == 2 && "${plugin}" == cubestor && "${local_dir}" == "${LOCAL_DIR}" ]] || continue
    # The binding is only a hint. A live PID must never be touched by the
    # stale-device sweep used while Cubelet is running.
    [[ -r "/sys/block/${base}/size" ]] || continue
    read -r size < "/sys/block/${base}/size" || continue
    [[ "${size}" =~ ^[0-9]+$ && "${size}" -gt 0 ]] || continue
    if [[ "${mode}" == stale || "${mode}" == list ]]; then
      [[ -r "/sys/block/${base}/pid" ]] || continue
      read -r kernel_pid < "/sys/block/${base}/pid" || continue
      [[ "${kernel_pid}" =~ ^[0-9]+$ && ! -d "/proc/${kernel_pid}" ]] || continue
    fi
    device="/dev/${base}"
    if [[ "${mode}" == list ]]; then
      log "stale ${device}"
      continue
    fi
    if [[ "${mode}" == stale ]] && fuser -s "${device}" 2>/dev/null; then
      log "busy ${device}: block device is still open"
      failed=$((failed + 1))
      continue
    fi
    if ! timeout 8s "${CUBESTORCLI_BIN}" -c "${CUBESTOR_CONF}" detach --device "${device}" >/dev/null 2>&1; then
      read -r size < "/sys/block/${base}/size" || size=0
      if [[ "${size}" =~ ^[0-9]+$ && "${size}" -gt 0 ]]; then
        log "failed to detach ${device}"
        failed=$((failed + 1))
        continue
      fi
    fi
    log "detached ${device}"
  done
  [[ "${mode}" != list ]] || return 0
  [[ "${failed}" -eq 0 ]]
}

# stop_cubestord terminates cubestord and waits for it to release its JuiceFS
# file handles. The ExecStop invocation runs in a fresh shell where the
# CUBESTORD_PID of `start` does not exist, so the pidfile written by cubestord
# itself is the only reliable handle. Skipping this wait is what made JuiceFS
# spin for its full 30s internal umount timeout and pushed the stop past
# TimeoutStopSec.
stop_cubestord() {
  local pid="${CUBESTORD_PID:-}"
  if [[ -z "${pid}" ]] && [[ -r "${CUBESTORD_PIDFILE}" ]]; then
    pid="$(cat "${CUBESTORD_PIDFILE}" 2>/dev/null)"
  fi
  if [[ -z "${pid}" ]] || ! [[ "${pid}" =~ ^[0-9]+$ ]]; then
    return 0
  fi
  kill "${pid}" >/dev/null 2>&1 || true
  # cubestord closes the shared/local images on exit; waiting here is what lets
  # the following JuiceFS umount complete immediately instead of timing out.
  local i
  for i in $(seq 1 100); do
    kill -0 "${pid}" 2>/dev/null || return 0
    sleep 0.1
  done
  log "cubestord (${pid}) did not exit after 10s; sending SIGKILL"
  kill -9 "${pid}" >/dev/null 2>&1 || true
  for i in $(seq 1 30); do
    kill -0 "${pid}" 2>/dev/null || return 0
    sleep 0.1
  done
}

stop_components() {
  set +e
  # cubestord first: it holds open handles on the JuiceFS mount, and
  # cleanup_nbd_devices detaches exports that only settle once it is gone.
  stop_cubestord
  cleanup_nbd_devices all
  docker stop --time 10 "${CONTAINER_NAME}" >/dev/null 2>&1
  [[ -n "${JFS_PID:-}" ]] && wait "${JFS_PID}" >/dev/null 2>&1
  if is_juicefs_mount; then
    fusermount -uz "${MOUNT_PATH}" 2>/dev/null || umount -l "${MOUNT_PATH}" 2>/dev/null
  fi
  mountpoint -q "${MOUNT_PATH}" && umount "${MOUNT_PATH}" >/dev/null 2>&1
  [[ "${CONTROL_SOCKET}" == /* ]] && rm -f "${CONTROL_SOCKET}"
}

is_endpoint_ready() {
  local endpoint="$1"
  if [[ "${endpoint}" == /* ]]; then
    [[ -S "${endpoint}" ]]
    return $?
  fi
  local host="${endpoint%:*}"
  local port="${endpoint##*:}"
  [[ -n "${host}" && "${port}" =~ ^[0-9]+$ ]] && (exec 3<>"/dev/tcp/${host}/${port}") >/dev/null 2>&1
}

# write_cubestor_conf emits the config shared by cubestord and cubestorcli.
# It is rewritten on every start so the frontend and paths always match .one-click.env.
write_cubestor_conf() {
  local dir
  dir="$(dirname "${CUBESTOR_CONF}")"
  mkdir -p "${dir}"
  local tmp
  tmp="$(mktemp "${CUBESTOR_CONF}.XXXXXX")"
  {
    cat <<EOF
# Generated by cubestor-mount.sh. Shared by cubestord and cubestorcli.
[common]
threads = ${CUBE_CUBESTOR_THREADS:-16}
pidfile = /run/cubestord.pid
log-level = ${CUBE_CUBESTOR_LOG_LEVEL:-info}
log-file = /var/log/cubestord.log
stats-file = /run/cubestord.stats
control-socket = ${CONTROL_SOCKET}

[frontend]
EOF
    case "${FRONTEND_TYPE}" in
      nvme)
        cat <<EOF
type = nvme
listen = 127.0.0.1:4420
io-queues = ${NVME_IO_QUEUES}
EOF
        ;;
      nbd)
        cat <<EOF
type = nbd
listen = 127.0.0.1:10809
EOF
        ;;
      *)
        rm -f "${tmp}"
        die "unsupported CUBE_CUBESTOR_FRONTEND '${FRONTEND_TYPE}' (expected nbd or nvme)"
        ;;
    esac
    cat <<EOF

[backend]
type = overlay
local-dir = ${LOCAL_DIR}
shared-dir = ${MOUNT_PATH}
follow = true
EOF
    if [[ -n "${CUBE_CUBESTOR_SYNC_IOPS:-}" || -n "${CUBE_CUBESTOR_SYNC_BANDWIDTH:-}" ]]; then
      printf '\n[cli]\n'
      [[ -n "${CUBE_CUBESTOR_SYNC_IOPS:-}" ]] && printf 'sync-iops = %s\n' "${CUBE_CUBESTOR_SYNC_IOPS}"
      [[ -n "${CUBE_CUBESTOR_SYNC_BANDWIDTH:-}" ]] && printf 'sync-bandwidth = %s\n' "${CUBE_CUBESTOR_SYNC_BANDWIDTH}"
    fi
  } > "${tmp}"
  chmod 0644 "${tmp}"
  mv -f "${tmp}" "${CUBESTOR_CONF}"
  log "wrote cubestor config ${CUBESTOR_CONF} (frontend=${FRONTEND_TYPE})"
}

do_start() {
  local option
  for option in ${EXTRA_OPTS}; do
    case "${option}" in
      --writeback=false|--writeback=False|--writeback=FALSE|--writeback=0|--writeback=f|--writeback=F) ;;
      --writeback|--writeback=*) die "Cubestor requires JuiceFS writeback disabled; set CUBE_CUBESTOR_MOUNT_OPTS=--writeback=false" ;;
    esac
  done
  trap stop_components EXIT INT TERM
  if [[ -z "${CUBE_CUBESTOR_META_URL:-}" ]]; then
    if [[ "${ONE_CLICK_DEPLOY_ROLE:-control}" == "compute" && -n "${ONE_CLICK_CONTROL_PLANE_IP:-}" ]]; then
      CUBE_CUBESTOR_META_URL="redis://${ONE_CLICK_CONTROL_PLANE_IP}:6381/0"
    elif [[ "${ONE_CLICK_DEPLOY_ROLE:-control}" != "compute" && -n "${CUBE_SANDBOX_NODE_IP:-}" ]]; then
      CUBE_CUBESTOR_META_URL="redis://${CUBE_SANDBOX_NODE_IP}:6381/0"
    fi
  fi
  [[ -n "${CUBE_CUBESTOR_META_URL:-}" ]] || die "CUBE_CUBESTOR_META_URL is not set"
  command -v docker >/dev/null 2>&1 || die "docker is not installed"
  command -v modprobe >/dev/null 2>&1 || die "modprobe is not installed"
  [[ -c /dev/fuse ]] || die "/dev/fuse is not available"
  [[ -x "${CUBESTORD_BIN}" ]] || die "cubestord is not executable: ${CUBESTORD_BIN}"
  [[ "${CACHE_SIZE_MB}" =~ ^[0-9]+$ ]] || die "CUBE_CUBESTOR_CACHE_SIZE_MB must be an integer"

  case "${FRONTEND_TYPE}" in
    nbd)
      modprobe nbd nbds_max="${CUBE_CUBESTOR_NBDS_MAX:-64}" max_part="${CUBE_CUBESTOR_NBD_MAX_PART:-8}"
      ;;
    nvme)
      command -v nvme >/dev/null 2>&1 || die "nvme CLI (nvme-cli) is required when CUBE_CUBESTOR_FRONTEND=nvme"
      modprobe nvme-tcp
      ;;
    *)
      die "unsupported CUBE_CUBESTOR_FRONTEND '${FRONTEND_TYPE}' (expected nbd or nvme)"
      ;;
  esac
  mkdir -p "${LOCAL_DIR}" "${MOUNT_PATH}" "${CACHE_DIR}"
  [[ "${CONTROL_SOCKET}" == /* ]] && mkdir -p "$(dirname "${CONTROL_SOCKET}")"
  [[ "$(findmnt -rn -T "${LOCAL_DIR}" -o FSTYPE)" == "xfs" ]] \
    || die "${LOCAL_DIR} must be backed by XFS"

  is_juicefs_mount && {
    fusermount -uz "${MOUNT_PATH}" 2>/dev/null || umount -l "${MOUNT_PATH}" 2>/dev/null || true
  }
  ensure_shared_mountpoint
  docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true

  local -a meta_env_args=()
  if [[ -n "${CUBE_CUBESTOR_META_PASSWORD:-}" ]]; then
    export META_PASSWORD="${CUBE_CUBESTOR_META_PASSWORD}"
    meta_env_args+=(--env META_PASSWORD)
  fi
  log "mounting JuiceFS at ${MOUNT_PATH}"
  # shellcheck disable=SC2086 # READ_OPTS and EXTRA_OPTS are option lists.
  docker run --rm --name "${CONTAINER_NAME}" \
    --device /dev/fuse \
    --cap-add SYS_ADMIN \
    "${meta_env_args[@]}" \
    --mount "type=bind,source=${MOUNT_PATH},target=${MOUNT_PATH},bind-propagation=rshared" \
    --mount "type=bind,source=${CACHE_DIR},target=${CACHE_DIR}" \
    --entrypoint juicefs \
    "${JFS_IMAGE}" mount \
    --no-usage-report \
    --cache-dir "${CACHE_DIR}" \
    --cache-size "${CACHE_SIZE_MB}" \
    ${READ_OPTS} \
    ${EXTRA_OPTS} \
    "${CUBE_CUBESTOR_META_URL}" "${MOUNT_PATH}" &
  JFS_PID=$!

  for _ in $(seq 1 "${CUBE_CUBESTOR_MOUNT_WAIT_SECONDS:-30}"); do
    is_juicefs_mount && break
    kill -0 "${JFS_PID}" 2>/dev/null || die "JuiceFS mount container exited"
    sleep 1
  done
  is_juicefs_mount || die "${MOUNT_PATH} is not a JuiceFS mount"

  write_cubestor_conf

  [[ "${CONTROL_SOCKET}" == /* ]] && rm -f "${CONTROL_SOCKET}"
  log "starting cubestord (frontend=${FRONTEND_TYPE}, control=${CONTROL_SOCKET})"
  "${CUBESTORD_BIN}" -c "${CUBESTOR_CONF}" &
  CUBESTORD_PID=$!
  for _ in $(seq 1 50); do
    if is_endpoint_ready "${CONTROL_SOCKET}"; then
      break
    fi
    kill -0 "${CUBESTORD_PID}" 2>/dev/null || die "cubestord exited before becoming ready (${CONTROL_SOCKET})"
    sleep 0.1
  done
  is_endpoint_ready "${CONTROL_SOCKET}" || die "cubestord did not become ready on ${CONTROL_SOCKET}"
  log "Cubestor data plane is ready"

  local rc=0
  wait -n "${JFS_PID}" "${CUBESTORD_PID}" || rc=$?
  die "Cubestor child process exited unexpectedly (status=${rc})"
}

case "${1:-}" in
  start) do_start ;;
  stop) stop_components ;;
  cleanup-stale-nbd) cleanup_nbd_devices stale ;;
  list-stale-nbd) cleanup_nbd_devices list ;;
  *) die "usage: $0 start|stop|cleanup-stale-nbd|list-stale-nbd" ;;
esac
