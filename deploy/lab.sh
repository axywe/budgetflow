#!/usr/bin/env bash
# Build, deploy and run the Linux experiment harness on the configured lab.

set -euo pipefail

root="$(cd "$(dirname "$0")/.." && pwd)"
cd "$root"

usage() {
    cat <<'EOF'
usage: deploy/lab.sh build
       deploy/lab.sh deploy
       deploy/lab.sh fetch
       deploy/lab.sh status
       deploy/lab.sh dry-run [labrun flags]
       deploy/lab.sh calibrate [labrun flags]
       deploy/lab.sh batch [labrun flags]
       deploy/lab.sh overnight
EOF
}

build_linux() {
    mkdir -p bin/linux-amd64
    CGO_ENABLED=0 GOOS=linux GOARCH=amd64 \
        go build -trimpath -buildvcs=false -o bin/linux-amd64/ ./cmd/...
}

load_config() {
    if ! git check-ignore -q deploy/hosts.env; then
        echo "deploy/hosts.env is not protected by .gitignore" >&2
        exit 1
    fi
    if [ ! -f deploy/hosts.env ]; then
        echo "deploy/hosts.env is missing" >&2
        exit 1
    fi
    set -a
    # shellcheck disable=SC1091
    . deploy/hosts.env
    set +a

    : "${LAB_HOST:?LAB_HOST is required}"
    : "${LAB_USER:?LAB_USER is required}"
    : "${LAB_PORT:?LAB_PORT is required}"
    : "${LAB_SSH_KEY:?LAB_SSH_KEY is required}"
    : "${LAB_DIR:?LAB_DIR is required}"
    : "${LAB_KNOWN_HOSTS:?LAB_KNOWN_HOSTS is required}"

    case "$LAB_DIR" in
        /*) ;;
        *) echo "LAB_DIR must be an absolute path" >&2; exit 1 ;;
    esac
    if [[ ! "$LAB_DIR" =~ ^/[A-Za-z0-9._/-]+$ ]]; then
        echo "LAB_DIR contains unsupported characters" >&2
        exit 1
    fi
    [ -f "$LAB_SSH_KEY" ] || { echo "configured SSH key does not exist" >&2; exit 1; }
    [ -f "$LAB_KNOWN_HOSTS" ] || { echo "configured known_hosts does not exist" >&2; exit 1; }

    ssh_opts=(
        -i "$LAB_SSH_KEY"
        -p "$LAB_PORT"
        -o BatchMode=yes
        -o "UserKnownHostsFile=$LAB_KNOWN_HOSTS"
        -o StrictHostKeyChecking=accept-new
    )
    if [ -n "${LAB_SSH_OPTS:-}" ]; then
        read -r -a extra_ssh_opts <<<"$LAB_SSH_OPTS"
        ssh_opts+=("${extra_ssh_opts[@]}")
    fi
    remote="$LAB_USER@$LAB_HOST"

    printf -v rsync_shell 'ssh'
    for value in "${ssh_opts[@]}"; do
        printf -v quoted '%q' "$value"
        rsync_shell+=" $quoted"
    done
}

remote_run() {
    printf -v command 'cd %q && exec' "$LAB_DIR"
    for value in "$@"; do
        printf -v quoted '%q' "$value"
        command+=" $quoted"
    done
    ssh "${ssh_opts[@]}" "$remote" "$command"
}

deploy_files() {
    build_linux
    # LAB_DIR itself cannot be created by remote_run, which cd's into it first.
    printf -v bootstrap 'mkdir -p %q' "$LAB_DIR"
    ssh "${ssh_opts[@]}" "$remote" "$bootstrap"
    remote_run mkdir -p bin/linux-amd64 experiments
    rsync -az --delete -e "$rsync_shell" \
        bin/linux-amd64/ "$remote:$LAB_DIR/bin/linux-amd64/"
    rsync -az --delete --exclude out/ -e "$rsync_shell" \
        experiments/ "$remote:$LAB_DIR/experiments/"
}

fetch_results() {
    mkdir -p experiments/out
    rsync -az -e "$rsync_shell" \
        "$remote:$LAB_DIR/experiments/out/" experiments/out/
}

run_and_fetch() {
    local exit_code=0
    if remote_run bin/linux-amd64/labrun \
        -root . -bin-dir bin/linux-amd64 -lab-user "$LAB_USER" "$@"; then
        :
    else
        exit_code=$?
    fi
    fetch_results
    return "$exit_code"
}

case "${1:-}" in
    build)
        build_linux
        ;;
    deploy)
        load_config
        deploy_files
        ;;
    fetch)
        load_config
        fetch_results
        ;;
    dry-run)
        shift
        load_config
        run_and_fetch -dry-run "$@"
        ;;
    calibrate)
        shift
        load_config
        deploy_files
        run_and_fetch -mode calibrate "$@"
        ;;
    batch)
        shift
        load_config
        deploy_files
        run_and_fetch -mode batch "$@"
        ;;
    status)
        load_config
        remote_run bash experiments/scripts/status.sh
        ;;
    overnight)
        load_config
        deploy_files
        # setsid detaches from the SSH session so the queue survives disconnection.
        printf -v launch 'cd %q && mkdir -p experiments/out && setsid nohup bash experiments/scripts/overnight.sh %q > experiments/out/overnight.log 2>&1 < /dev/null & sleep 1; pgrep -x labrun > /dev/null && echo "queue started" || echo "queue did not start"' \
            "$LAB_DIR" "$LAB_USER"
        ssh "${ssh_opts[@]}" "$remote" "$launch"
        ;;
    help|-h|--help)
        usage
        ;;
    *)
        usage >&2
        exit 2
        ;;
esac
