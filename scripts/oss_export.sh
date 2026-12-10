#!/usr/bin/env bash
set -euo pipefail

source_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
destination_arg="${1:-}"
destination=""
audit_tmp=""
destination_created=0
export_ready=0

fail() {
  printf 'OSS export blocked: %s\n' "$1" >&2
  exit 1
}

cleanup() {
  [[ -z "$audit_tmp" ]] || rm -rf "$audit_tmp"
  if [[ "$destination_created" -eq 1 && "$export_ready" -eq 0 ]]; then
    rm -rf "$destination"
  fi
}
trap cleanup EXIT

[[ -n "$destination_arg" ]] || fail "usage: OSS_LICENSE=<approved-license> $0 <empty-destination>"
[[ -f "$source_root/LICENSE" ]] || fail "LICENSE is absent; select and add a license before exporting"
case "${OSS_LICENSE:-}" in
  MIT) license_marker='MIT License' ;;
  Apache-2.0) license_marker='Apache License' ;;
  AGPL-3.0) license_marker='GNU Affero General Public License' ;;
  *) fail "set OSS_LICENSE to the owner-approved SPDX identifier" ;;
esac
rg -q "$license_marker" "$source_root/LICENSE" || fail "LICENSE does not match OSS_LICENSE"
command -v gitleaks >/dev/null || fail "install gitleaks before exporting"
command -v trufflehog >/dev/null || fail "install trufflehog before exporting"
command -v rg >/dev/null || fail "install ripgrep before exporting"

destination_parent="$(cd "$(dirname "$destination_arg")" && pwd)"
destination="$destination_parent/$(basename "$destination_arg")"
case "$destination" in
  "$source_root"|"$source_root"/*) fail "destination must be outside the working server tree" ;;
esac
[[ ! -e "$destination" ]] || fail "destination must not already exist"

mkdir -p "$destination"
destination_created=1
cp "$source_root"/*.go "$source_root"/go.mod "$source_root"/go.sum \
  "$source_root"/.gitignore "$source_root"/.env.example \
  "$source_root"/.pre-commit-config.yaml "$source_root"/README.md \
  "$source_root"/SECURITY.md "$source_root"/LICENSE \
  "$source_root"/ops_probe.py "$source_root"/test_ops_probe.py \
  "$source_root"/test_admin_ui.py "$source_root"/admin_ui_test.mjs \
  "$destination/"
cp -R "$source_root/migrations" "$destination/"
cp -R "$source_root/admin_ui" "$destination/"
cp -R "$source_root/branding" "$destination/"
cp -R "$source_root/scripts" "$destination/"
cp -R "$source_root/.github" "$destination/"

if find "$destination" -type f -size +250k -print -quit | rg -q .; then
  rm -rf "$destination"
  fail "clean-room export contains a file larger than 250 KB"
fi
if find "$destination" \( -type d -name '__pycache__' -o -type f \( -name '.env' -o -name '.env.*' \
  -o -name '*.dump' -o -name '*.sql.gz' -o -name '*.csv' -o -name '*.xlsx' \
  -o -name '*.pem' -o -name '*.key' -o -name '*.jpg' -o -name '*.png' \
  -o -name '*.webp' -o -name '*.pyc' -o -name '*.pyo' -o -name '.DS_Store' \
  -o -name 'genometa' \) ! -name '.env.example' \
  ! -path "$destination/branding/official_logo.png" \) -print -quit | rg -q .; then
  rm -rf "$destination"
  fail "clean-room export contains a forbidden environment, data, key, binary, cache, or media file"
fi

audit_tmp="$(mktemp -d)"
if ! gitleaks dir -v "$destination" >"$audit_tmp/gitleaks.log" 2>&1; then
  printf 'Scanner details are suppressed to keep matched values out of terminal output.\n' >&2
  fail "gitleaks reported an issue"
fi
if ! trufflehog filesystem --directory="$destination" --no-update >"$audit_tmp/trufflehog.log" 2>&1; then
  printf 'Scanner details are suppressed to keep matched values out of terminal output.\n' >&2
  fail "trufflehog reported an issue"
fi
if rg -l -i '(/Users/|[A-Z]:\\Users\\|\broot@|\b10\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\b|\b172\.(1[6-9]|2[0-9]|3[01])\.|\b192\.168\.[0-9]{1,3}\.[0-9]{1,3}\b|\b100\.(6[4-9]|[7-9][0-9])\.)' "$destination" --glob '!scripts/oss_export.sh' >"$audit_tmp/fingerprint-paths" 2>"$audit_tmp/rg.log"; then
  fail "clean-room export contains a personal path, root login, or private IPv4 address"
else
  rg_status=$?
  [[ "$rg_status" -eq 1 ]] || fail "ripgrep fingerprint audit failed"
fi

git -C "$destination" init --initial-branch=main
export_ready=1
printf 'Local clean-room export created at %s\n' "$destination"
printf 'No remote was configured. Review the staged file list and complete the owner-approved publication gates separately.\n'
