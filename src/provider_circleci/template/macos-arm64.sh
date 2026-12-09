#!/bin/bash
# The host template supplied by the protected CircleCI configuration branch.
set -euo pipefail
umask 077
phase=preflight
trap 'status=$?; printf "RunnerMeld host phase=%s status=%s\n" "$phase" "$status" >&2' ERR
native_args=()
job_env=RM_CONTROL_URL,CIRCLE_OIDC_TOKEN_V3
if test "${1:-}" = --native-context; then
    native_args=(--native-context)
    job_env=RM_HOST_BOOTSTRAP,CIRCLE_JOB
fi
test "$(uname -s):$(uname -m)" = "Darwin:arm64"
test "$(git rev-parse HEAD)" = "${RM_SOURCE_REVISION:?}"
test "$CIRCLE_SHA1" = "$RM_SOURCE_REVISION"
root="$(git rev-parse --show-toplevel)"
chmod go-rwx "$HOME" "$root"
py="$(command -v python3)"
"$py" -I -c 'import sys; sys.exit(sys.version_info < (3, 11))'
scratch="$(mktemp -d "$HOME/runnermeld-circleci.XXXXXXXX")"
trap 'rm -rf -- "$scratch"' EXIT
phase=rust-toolchain
export PATH="$HOME/.cargo/bin:$PATH"
if ! command -v cargo >/dev/null || ! command -v rustc >/dev/null; then
    # The Xcode executor is not guaranteed to have Rust. Pin the official
    # installer and compiler, and keep their files inside this throwaway host.
    rustup="$scratch/rustup-init"
    curl --fail --silent --show-error --proto '=https' --connect-timeout 10 --max-time 90 \
        -o "$rustup" https://static.rust-lang.org/rustup/archive/1.28.2/aarch64-apple-darwin/rustup-init
    printf "%s  %s\n" 20ef5516c31b1ac2290084199ba77dbbcaa1406c45c1d978ca68558ef5964ef5 "$rustup" \
        | /usr/bin/shasum -a 256 -c -
    chmod 700 "$rustup"
    export RUSTUP_HOME="$scratch/rustup" CARGO_HOME="$scratch/cargo"
    env -u RM_HOST_BOOTSTRAP -u CIRCLE_OIDC_TOKEN -u CIRCLE_OIDC_TOKEN_V2 -u CIRCLE_OIDC_TOKEN_V3 \
        "$rustup" -y --no-modify-path --profile minimal --default-host aarch64-apple-darwin --default-toolchain 1.86.0
    export PATH="$CARGO_HOME/bin:$PATH"
fi
command -v cargo >/dev/null
command -v rustc >/dev/null
# Build the already-versioned native supervisor from the pinned source and lockfile.
phase=build-supervisor
env -u RM_HOST_BOOTSTRAP -u CIRCLE_OIDC_TOKEN -u CIRCLE_OIDC_TOKEN_V2 -u CIRCLE_OIDC_TOKEN_V3 "$py" -I \
    packages/provider-base/build_host.py "$scratch/archive" --target-dir "$scratch/rust"
archive="$(find "$scratch/archive" -name '*-macos-arm64.zip' -type f)"
test -f "$archive"
read -r archive_sha _ < "$archive.sha256"
phase=runner-download
runner="$scratch/native"
curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
    --connect-timeout 10 --max-time 60 -o "$runner" \
    https://dl.gitea.com/gitea-runner/0.2.13/act_runner-0.2.13-darwin-arm64
phase=workload-account
account=rm-gitea
test -z "$(sudo -n /usr/bin/dscl . -search /Users RecordName "$account")"
test -z "$(sudo -n /usr/bin/dscl . -search /Groups RecordName "$account")"
isolated_id=
for candidate in $(/usr/bin/jot 60 540); do
    if test -z "$(sudo -n /usr/bin/dscl . -search /Users UniqueID "$candidate")" &&
       test -z "$(sudo -n /usr/bin/dscl . -search /Groups PrimaryGroupID "$candidate")"; then
        isolated_id=$candidate
        break
    fi
done
test -n "$isolated_id"
sudo -n /usr/bin/dscl . -create "/Groups/$account" PrimaryGroupID "$isolated_id"
sudo -n /usr/bin/dscl . -create "/Users/$account" UniqueID "$isolated_id"
sudo -n /usr/bin/dscl . -create "/Users/$account" PrimaryGroupID "$isolated_id"
sudo -n /usr/bin/dscl . -create "/Users/$account" NFSHomeDirectory /var/empty
sudo -n /usr/bin/dscl . -create "/Users/$account" UserShell /usr/bin/false
sudo -n /usr/bin/dscl . -create "/Users/$account" Password '*'
sudo -n /usr/bin/dscl . -create "/Users/$account" IsHidden 1
test "$(id -u "$account")" = "$isolated_id"
test "$(id -g "$account")" = "$isolated_id"
if id -Gn "$account" | grep -Eq '(^|[[:space:]])(admin|wheel|sudo|docker)([[:space:]]|$)' ||
   sudo -n -u "$account" /bin/test -x "$HOME" ||
   sudo -n -u "$account" /bin/test -x "$root" ||
   sudo -n -u "$account" /bin/test -w /var/run/docker.sock; then
    echo "The Runner account can access the CI controller" >&2
    exit 1
fi
phase=managed-runner
sudo -n --preserve-env="RM_PIPELINE_ID,RM_RESOURCE_ID,RM_OPERATION_ID,RM_SOURCE_REVISION,CIRCLE_SHA1,CIRCLE_WORKFLOW_ID,CIRCLE_BUILD_NUM,$job_env" \
    "$py" -I -c \
    'import runpy,sys; sys.path.insert(0,sys.argv.pop(1)); runpy.run_module("provider_circleci.host_job",run_name="__main__",alter_sys=True)' \
    "$root/src" --archive "$archive" --archive-sha256 "$archive_sha" \
    --runner "$runner" --runner-sha256 19be6225f888c264021b77006eec9b7ee434158cef1f5f0614c9ec612efcf512 \
    --account "$account" "${native_args[@]}"
