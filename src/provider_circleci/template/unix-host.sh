#!/bin/bash
# Fixed executor choices; the checked-out revision and host architecture must match.
set -euo pipefail
umask 077
phase=preflight
trap 'status=$?; printf "RunnerMeld host phase=%s status=%s\\n" "$phase" "$status" >&2' ERR
spec=$1
grant="${RM_HOST_BOOTSTRAP:?}"
unset RM_HOST_BOOTSTRAP
case "$spec:$(uname -s):$(uname -m)" in
  macos-arm64:Darwin:arm64)
    rust_target=aarch64-apple-darwin
    rust_hash=20ef5516c31b1ac2290084199ba77dbbcaa1406c45c1d978ca68558ef5964ef5
    runner_target=darwin-arm64
    runner_hash=19be6225f888c264021b77006eec9b7ee434158cef1f5f0614c9ec612efcf512
    ;;
  linux-x64:Linux:x86_64)
    rust_target=x86_64-unknown-linux-gnu
    rust_hash=20a06e644b0d9bd2fbdbfd52d42540bdde820ea7df86e92e533c073da0cdd43c
    runner_target=linux-amd64
    runner_hash=3acac8b506ac8cadc88a55155b5d6378f0fab0b8f62d1e0c0450f4ccd69733e2
    ;;
  linux-arm64:Linux:aarch64)
    rust_target=aarch64-unknown-linux-gnu
    rust_hash=e3853c5a252fca15252d07cb23a1bdd9377a8c6f3efa01531109281ae47f841c
    runner_target=linux-arm64
    runner_hash=0b79090cd6e06adbe4f10dac500b16abae9504b70948ea94b7f888e84fae12f9
    ;;
  *) exit 1 ;;
esac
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
without_secrets=(env -u RM_HOST_BOOTSTRAP -u CIRCLE_OIDC_TOKEN -u CIRCLE_OIDC_TOKEN_V2 -u CIRCLE_OIDC_TOKEN_V3)
if ! rustc --version 2>/dev/null | awk 'NR==1 {split($2,v,"."); if(v[1]>1 || (v[1]==1 && v[2]>=89)) ok=1} END {exit !ok}' || ! command -v cargo >/dev/null; then
    rustup="$scratch/rustup-init"
    curl --fail --silent --show-error --proto '=https' --connect-timeout 10 --max-time 90 \
        -o "$rustup" "https://static.rust-lang.org/rustup/archive/1.28.2/$rust_target/rustup-init"
    printf "%s  %s\\n" "$rust_hash" "$rustup" | shasum -a 256 -c -
    chmod 700 "$rustup"
    export RUSTUP_HOME="$scratch/rustup" CARGO_HOME="$scratch/cargo"
    "${without_secrets[@]}" "$rustup" -y --no-modify-path --profile minimal --default-host "$rust_target" --default-toolchain 1.89.0
    export PATH="$CARGO_HOME/bin:$PATH"
fi
phase=build-supervisor
"${without_secrets[@]}" "$py" -I packages/provider-base/build_host.py "$scratch/archive" --target-dir "$scratch/rust"
archive="$(find "$scratch/archive" -name "*-$spec.zip" -type f)"
test -f "$archive"
read -r archive_sha _ < "$archive.sha256"
phase=runner-download
runner="$scratch/native"
curl --fail --silent --show-error --location --proto '=https' --proto-redir '=https' \
    --connect-timeout 10 --max-time 60 -o "$runner" \
    "https://dl.gitea.com/gitea-runner/0.2.13/act_runner-0.2.13-$runner_target"
phase=workload-account
account=rm-gitea
if test "$spec" = macos-arm64; then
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
else
    if getent passwd "$account" || getent group "$account"; then exit 1; fi
    sudo -n /usr/sbin/useradd --create-home --user-group --shell /usr/sbin/nologin "$account"
    test "$(id -u "$account")" -ge 1000
    test "$(id -G "$account")" = "$(id -g "$account")"
    if sudo -n -u "$account" test -x "$HOME" || sudo -n -u "$account" test -x "$root" ||
       sudo -n -u "$account" test -w /var/run/docker.sock; then
        exit 1
    fi
fi
phase=managed-runner
RM_HOST_BOOTSTRAP="$grant" sudo -n --preserve-env=RM_PIPELINE_ID,RM_RESOURCE_ID,RM_OPERATION_ID,RM_SOURCE_REVISION,CIRCLE_SHA1,CIRCLE_WORKFLOW_ID,CIRCLE_JOB,RM_SPEC,RM_HOST_BOOTSTRAP \
    "$py" -I -c \
    'import runpy,sys; sys.path.insert(0,sys.argv.pop(1)); runpy.run_module("provider_circleci.host_job",run_name="__main__",alter_sys=True)' \
    "$root/src" --archive "$archive" --archive-sha256 "$archive_sha" \
    --runner "$runner" --runner-sha256 "$runner_hash" --account "$account" --spec "$spec"
