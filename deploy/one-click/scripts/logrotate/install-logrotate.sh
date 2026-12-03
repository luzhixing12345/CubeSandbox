#!/usr/bin/env bash
# SPDX-License-Identifier: Apache-2.0
# Copyright (C) 2026 Tencent. All rights reserved.
#
# Install host logrotate policies and the shared timer.
# Failures must not abort one-click install.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

log() { echo "[one-click-logrotate] $*" >&2; }
die() { echo "[one-click-logrotate] ERROR: $*" >&2; exit 1; }

escape_sed() { printf '%s' "$1" | sed -e 's/[|&\\]/\\&/g'; }
# Render @KEY@ placeholders without the sed escaping pitfalls: the values here
# are paths and integers, and logrotate policy is not a place for quoting games.
render_template() {
  local src="$1" dst="$2"
  shift 2
  local key value content
  content="$(cat "${src}")"
  while (( $# >= 2 )); do
    key="$1"; value="$2"; shift 2
    content="${content//@${key}@/${value}}"
  done
  printf '%s\n' "${content}" >"${dst}"
}


require_root() {
  [[ "${EUID}" -eq 0 || "${ONE_CLICK_LOGROTATE_ALLOW_NONROOT:-0}" == "1" ]] \
    || die "this script must run as root"
}

resolve_logrotate() {
  local c
  if [[ -n "${ONE_CLICK_LOGROTATE_BIN:-}" ]]; then
    if [[ -f "${ONE_CLICK_LOGROTATE_BIN}" && -x "${ONE_CLICK_LOGROTATE_BIN}" ]]; then
      printf '%s\n' "${ONE_CLICK_LOGROTATE_BIN}"
      return 0
    fi
    log "WARNING: logrotate override ${ONE_CLICK_LOGROTATE_BIN} is unavailable; trying system paths"
  fi
  if c="$(command -v logrotate 2>/dev/null)" && [[ -x "${c}" ]]; then
    printf '%s\n' "${c}"; return 0
  fi
  [[ -x /usr/sbin/logrotate ]] && { printf '%s\n' /usr/sbin/logrotate; return 0; }
  [[ -x /usr/bin/logrotate ]] && { printf '%s\n' /usr/bin/logrotate; return 0; }
  return 1
}

ensure_logrotate() {
  resolve_logrotate >/dev/null && return 0
  [[ "${ONE_CLICK_LOGROTATE_SKIP_PKG_INSTALL:-0}" == "1" ]] && return 1
  if command -v apt-get >/dev/null 2>&1; then
    log "installing logrotate via apt-get..."
    DEBIAN_FRONTEND=noninteractive apt-get update -qq \
      && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq logrotate \
      || return 1
  elif command -v dnf >/dev/null 2>&1; then
    log "installing logrotate via dnf..."
    dnf install -y logrotate || return 1
  elif command -v yum >/dev/null 2>&1; then
    log "installing logrotate via yum..."
    yum install -y logrotate || return 1
  else
    return 1
  fi
  resolve_logrotate >/dev/null
}

render_service() {
  local src="$1" dst="$2" bin="$3" policy="$4" tmp
  tmp="$(mktemp)"
  sed \
    -e "s|@LOGROTATE@|$(escape_sed "${bin}")|g" \
    -e "s|@POLICY@|$(escape_sed "${policy}")|g" \
    "${src}" >"${tmp}"
  install -m 0644 "${tmp}" "${dst}"
  rm -f "${tmp}"
}

# An earlier install may have left the timer enabled. Keep it untouched (this
# script never stops rotation), but say what it will do next.
warn_existing_timer() {
  [[ -e "${UNIT_DIR}/cube-sandbox-logrotate.timer" ]] || return 0
  log "WARNING: existing cube-sandbox-logrotate.timer left untouched: $*"
}

# Some logrotate parse problems (for example an unknown directive) are only
# reported as "error: ... unknown option ... -- ignoring line" with a zero exit
# status, so check both the exit code and the debug output. Only lines that
# start with "error:" count: --debug also echoes the log path ("rotating
# pattern: ..."), which may itself contain that text. --debug writes nothing;
# the temporary state file keeps the real rotation state untouched. Validate a
# staged copy first so a rejected upgrade never overwrites the live policy.
# The caller decides what a rejection means for the timer.
validate_policy() {
  local src="$1" dst="$2" out_dir out_file candidate rejected rc
  out_dir="$(mktemp -d)"
  candidate="${out_dir}/$(basename "${dst}")"
  # logrotate refuses config files owned by non-root when running as root.
  install -m 0644 "${src}" "${candidate}"
  out_file="${out_dir}/logrotate.out"
  rc=0
  "${LOGROTATE_BIN}" --debug --state "${out_dir}/status" "${candidate}" \
    >"${out_file}" 2>&1 || rc=$?
  if [[ "${rc}" -ne 0 ]] || grep -q '^error:' "${out_file}"; then
    rejected="$(dirname "$(dirname "${dst}")")/$(basename "${dst}").rejected.$(date +%s)"
    install -d -m 0755 "$(dirname "${rejected}")"
    install -m 0644 "${src}" "${rejected}"
    log "WARNING: logrotate rejected the packaged policy for ${dst}"
    log "         rejected policy saved for diagnosis: ${rejected}"
    sed -n '1,40p' "${out_file}" >&2
    rm -rf "${out_dir}"
    return 1
  fi
  rm -rf "${out_dir}"
}

cleanup_work_dir() {
  [[ -n "${LOGROTATE_WORK_DIR:-}" ]] && rm -rf -- "${LOGROTATE_WORK_DIR}"
  return 0
}

# Cubestor's rotation target, resolved the same way cubestor-mount.sh resolves
# it for cubestor.conf's log-file. Returns 1 when the path is unusable as a
# rotation target, which means "do not install a policy for it".
resolve_cubestor_log() {
  local path="$1"
  [[ "${path}" == /* ]] || { log "WARNING: CUBE_CUBESTOR_LOG_FILE must be absolute; got '${path}'"; return 1; }
  # logrotate resolves globs and symlinks itself; a policy pointing at either
  # would rotate something other than the file cubestord writes.
  if [[ "${path}" == *'*'* || "${path}" == *'?'* || "${path}" == *'['* ]]; then
    log "WARNING: CUBE_CUBESTOR_LOG_FILE must not contain glob characters; got '${path}'"
    return 1
  fi
  # An existing target must be a plain regular file: rotating a symlink or a
  # device node would either follow it or corrupt something else.
  if [[ -L "${path}" ]]; then
    log "WARNING: CUBE_CUBESTOR_LOG_FILE is a symlink; refusing to rotate it (${path})"
    return 1
  fi
  if [[ -e "${path}" && ! -f "${path}" ]]; then
    log "WARNING: CUBE_CUBESTOR_LOG_FILE is not a regular file; refusing to rotate it (${path})"
    return 1
  fi
}

# Render the cubestor rotation policy. Rotation is off by default because the
# service is opt-in: a node that never enables Cubestor should not carry an
# hourly check for a file that will never exist.
render_cubestor_policy() {
  local dst="$1" size="$2" rotate="$3" logfile="$4"
  render_template "${CUBESTOR_POLICY_SRC}" "${dst}" \
    LOG "${logfile}" SIZE "${size}" ROTATE "${rotate}"
}

# Report a storage policy that could not be refreshed. The host policy and the
# shared timer are handled independently: a storage-side problem never costs
# CubeShim and VMM their rotation.
skip_storage_policy() {
  if [[ -e "${S3LVOL_DST}" ]]; then
    log "WARNING: $*; live storage policy left untouched: ${S3LVOL_DST}"
  else
    log "WARNING: $*; storage log rotation is not installed"
  fi
}

main() {
  POLICY_SRC="${CUBE_SANDBOX_LOGROTATE_POLICY_SRC:-${SCRIPT_DIR}/cubesandbox}"
  SERVICE_SRC="${CUBE_SANDBOX_LOGROTATE_SERVICE_SRC:-${SCRIPT_DIR}/cube-sandbox-logrotate.service}"
  TIMER_SRC="${CUBE_SANDBOX_LOGROTATE_TIMER_SRC:-${SCRIPT_DIR}/cube-sandbox-logrotate.timer}"
  POLICY_DST="${CUBE_SANDBOX_LOGROTATE_POLICY_DST:-/etc/cube-sandbox/logrotate.d/cubesandbox}"
  LEGACY_DST="${CUBE_SANDBOX_LOGROTATE_LEGACY_DST:-/etc/logrotate.d/cubesandbox}"
  UNIT_DIR="${ONE_CLICK_SYSTEMD_UNIT_INSTALL_DIR:-/etc/systemd/system}"
  S3LVOL_DST="$(dirname "${POLICY_DST}")/s3lvol"
  CUBESTOR_POLICY_SRC="${CUBE_SANDBOX_LOGROTATE_CUBESTOR_SRC:-${SCRIPT_DIR}/cubestor}"
  CUBESTOR_DST="$(dirname "${POLICY_DST}")/cubestor"
  require_root
  [[ -f "${POLICY_SRC}" && -f "${SERVICE_SRC}" && -f "${TIMER_SRC}" ]] \
    || die "logrotate sources missing under ${SCRIPT_DIR}"

  # Storage policy action: "install" a validated candidate, "keep" whatever is
  # live (enabled but the candidate is unusable), or "remove" (disabled).
  local s3_candidate="" s3_action="remove"
  # Cubestor follows the same three-state model, driven by its own switch. The
  # policy is rendered rather than copied because its target path comes from
  # CUBE_CUBESTOR_LOG_FILE and must match cubestor.conf's log-file.
  local cubestor_candidate="" cubestor_action="remove"
  LOGROTATE_WORK_DIR="$(mktemp -d)"
  trap cleanup_work_dir EXIT
  if [[ "${ONE_CLICK_ENABLE_S3LVOL:-0}" == "1" ]]; then
    s3_candidate="${LOGROTATE_WORK_DIR}/s3lvol"
    s3_action="install"
    if ! python3 "${SCRIPT_DIR}/s3lvol_policy.py" render "${SCRIPT_DIR}/s3lvol" >"${s3_candidate}"; then
      skip_storage_policy "could not render storage log policy"
      s3_action="keep"
    fi
  fi
  if [[ "${ONE_CLICK_ENABLE_CUBESTOR:-0}" == "1" ]]; then
    if [[ ! -f "${CUBESTOR_POLICY_SRC}" ]]; then
      log "WARNING: cubestor log policy template missing (${CUBESTOR_POLICY_SRC}); cubestor log rotation is not installed"
    elif resolve_cubestor_log "${CUBE_CUBESTOR_LOG_FILE:-/var/log/cubestord.log}"; then
      cubestor_candidate="${LOGROTATE_WORK_DIR}/cubestor"
      cubestor_action="install"
      render_cubestor_policy "${cubestor_candidate}" \
        "${CUBE_CUBESTOR_LOG_ROTATE_SIZE:-256M}" \
        "${CUBE_CUBESTOR_LOG_ROTATE_COUNT:-8}" \
        "${CUBE_CUBESTOR_LOG_FILE:-/var/log/cubestord.log}"
    else
      # Enabling the backend with an unusable log target is a configuration
      # error worth surfacing, but it must not cost the other policies.
      log "WARNING: cubestor log rotation skipped for '${CUBE_CUBESTOR_LOG_FILE:-/var/log/cubestord.log}'"
      cubestor_action="keep"
    fi
  fi

  if ! ensure_logrotate; then
    install -d -m 0755 "$(dirname "${POLICY_DST}")"
    # Stage first-install policies only. An unvalidated upgrade must not
    # overwrite policies still used by an existing timer.
    [[ -e "${POLICY_DST}" ]] || install -m 0644 "${POLICY_SRC}" "${POLICY_DST}"
    case "${s3_action}" in
      install) [[ -e "${S3LVOL_DST}" ]] || install -m 0644 "${s3_candidate}" "${S3LVOL_DST}" ;;
      remove) rm -f "${S3LVOL_DST}" ;;
    esac
    case "${cubestor_action}" in
      install) [[ -e "${CUBESTOR_DST}" ]] || install -m 0644 "${cubestor_candidate}" "${CUBESTOR_DST}" ;;
      remove) rm -f "${CUBESTOR_DST}" ;;
    esac
    log "WARNING: logrotate missing; policies staged but timer not installed or enabled"
    log "         install logrotate, then re-run: bash ${SCRIPT_DIR}/install-logrotate.sh"
    warn_existing_timer "it cannot run without logrotate; disable it with: systemctl disable --now cube-sandbox-logrotate.timer"
    return 0
  fi
  LOGROTATE_BIN="$(resolve_logrotate)"
  if ! validate_policy "${POLICY_SRC}" "${POLICY_DST}"; then
    log "WARNING: host log policy rejected; timer not installed or enabled"
    if [[ -e "${POLICY_DST}" ]]; then
      log "         live policy left untouched: ${POLICY_DST}"
      warn_existing_timer "it keeps using the unchanged policy at ${POLICY_DST}"
    else
      warn_existing_timer "no live policy is installed; disable it with: systemctl disable --now cube-sandbox-logrotate.timer"
    fi
    return 0
  fi
  if [[ "${s3_action}" == "install" ]] && ! validate_policy "${s3_candidate}" "${S3LVOL_DST}"; then
    skip_storage_policy "storage log policy rejected"
    s3_action="keep"
  fi
  if [[ "${cubestor_action}" == "install" ]] && ! validate_policy "${cubestor_candidate}" "${CUBESTOR_DST}"; then
    log "WARNING: cubestor log policy rejected; cubestor log rotation not installed"
    cubestor_action="keep"
  fi

  install -d -m 0755 "$(dirname "${POLICY_DST}")"
  install -m 0644 "${POLICY_SRC}" "${POLICY_DST}"
  log "installed ${POLICY_DST}"
  case "${s3_action}" in
    install)
      install -m 0644 "${s3_candidate}" "${S3LVOL_DST}"
      log "installed ${S3LVOL_DST}"
      ;;
    remove) rm -f "${S3LVOL_DST}" ;;
  esac
  case "${cubestor_action}" in
    install)
      install -m 0644 "${cubestor_candidate}" "${CUBESTOR_DST}"
      log "installed ${CUBESTOR_DST} (rotating ${CUBE_CUBESTOR_LOG_FILE:-/var/log/cubestord.log} by size)"
      ;;
    remove)
      rm -f "${CUBESTOR_DST}"
      ;;
  esac
  install -d -m 0755 "${UNIT_DIR}"
  render_service "${SERVICE_SRC}" "${UNIT_DIR}/cube-sandbox-logrotate.service" \
    "${LOGROTATE_BIN}" "$(dirname "${POLICY_DST}")"
  install -m 0644 "${TIMER_SRC}" "${UNIT_DIR}/cube-sandbox-logrotate.timer"
  log "installed cube-sandbox-logrotate.service/timer (ExecStart=${LOGROTATE_BIN} $(dirname "${POLICY_DST}"))"

  if ! command -v systemctl >/dev/null 2>&1; then
    log "WARNING: systemctl not found; invoke logrotate on $(dirname "${POLICY_DST}") every minute by hand"
    return 0
  fi

  systemctl daemon-reload || log "WARNING: daemon-reload failed"
  if ! systemctl enable --now cube-sandbox-logrotate.timer; then
    log "WARNING: could not enable cube-sandbox-logrotate.timer"
    return 0
  fi
  # Reloading the unit alone does not re-arm an already active hourly timer.
  systemctl restart cube-sandbox-logrotate.timer || log "WARNING: could not restart logrotate timer"
  log "enabled cube-sandbox-logrotate.timer (minutely)"

  # Retire pre-#1895 hand-install under /etc/logrotate.d (avoid double rotation).
  if [[ -n "${LEGACY_DST}" && "${LEGACY_DST}" != "${POLICY_DST}" && -e "${LEGACY_DST}" ]]; then
    bak="$(dirname "$(dirname "${POLICY_DST}")")/legacy-cubesandbox.bak.$(date +%s)"
    log "WARNING: moving legacy ${LEGACY_DST} -> ${bak}"
    mv "${LEGACY_DST}" "${bak}" || log "WARNING: could not retire ${LEGACY_DST}"
  fi
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
