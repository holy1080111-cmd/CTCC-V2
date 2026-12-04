#!/usr/bin/env bash
# Provision only the sealed public inputs for the exact native PG3 proof.
set -eEuo pipefail
umask 077

readonly script=$(/usr/bin/readlink -f -- "$0")
readonly directory=${script%/*}
readonly processor="$directory/prepare_pg3_fresh_native_v1.py"
readonly worker="$directory/run_pg3_fresh_native_v1.py"
readonly artifacts=/root/work/ctcc-native-validation
readonly resources=/root/work/fresh-inputs

inner() {
    [[ $# == 14 && $EUID == 0 && $$ == 1 ]]
    local archive=$1 digest=$2 commit=$3 tree=$4 manifest=$5 support=$6
    local run_id=$7 attempt=$8 lane=$9 ns previous
    [[ $lane =~ ^[a-z][a-z0-9-]{0,39}$ ]]
    shift 9
    for ns in net mnt ipc pid uts; do
        previous=$1
        shift
        [[ $(/usr/bin/readlink "/proc/self/ns/$ns") != "$previous" ]]
    done
    /usr/bin/python3 -I -S -B -c \
        'import socket,sys; sys.exit(socket.if_nameindex() != [(1, "lo")])'

    /usr/bin/mount -t tmpfs -o size=3G,mode=0700,nosuid,nodev tmpfs /root
    [[ $(/usr/bin/stat -f -c %T /root) == tmpfs && $(/usr/bin/stat -c '%u:%g:%a' /root) == 0:0:700 ]]
    /usr/bin/mkdir -m 0700 /root/work
    cd /root/work
    /usr/bin/python3 -I -S -B "$processor" stage "$archive" "$support" "$commit" "$tree" "$digest" "$manifest" "$lane"
    if ! /usr/bin/python3 -I -S -B "$worker" \
        --archive "$resources/subject.tar" --archive-sha256 "$digest" \
        --commit "$commit" --tree "$tree" --manifest-sha256 "$manifest" \
        --fresh-request "$resources/fresh-request.private.json" --output "$artifacts" \
        --run-id "$run_id" --run-attempt "$attempt" --lane "$lane" > /root/work/worker.status 2>/dev/null; then
        /usr/bin/python3 -I -S -B "$processor" worker-status /root/work/worker.status refused
        return 2
    fi
    /usr/bin/python3 -I -S -B "$processor" worker-status /root/work/worker.status pass
    /usr/bin/python3 -I -S -B "$processor" collect "$artifacts" "$commit" "$tree" "$digest" "$manifest" "$run_id" "$attempt" "$lane"
}

if [[ ${1-} == _isolated_inner ]]; then
    shift
    inner "$@"
    exit
fi

[[ $EUID != 0 && ${GITHUB_ACTIONS-} == true && ${RUNNER_ENVIRONMENT-} == github-hosted ]]
[[ $(/usr/bin/uname -sm) == 'Linux x86_64' ]]
/usr/bin/grep -qx 'ID=ubuntu' /etc/os-release
/usr/bin/grep -qx 'VERSION_ID="24.04"' /etc/os-release

case ${1-} in
    fetch)
        [[ $# == 3 && $2 == /* && $3 == /* ]]
        /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C LANG=C \
            /usr/bin/python3 -I -S -B "$processor" fetch "$2" "$3"
        ;;
    run)
        shift
        [[ $# == 9 || $# == 10 ]]
        archive=$1 digest=$2 commit=$3 tree=$4 manifest=$5 support=$6 output=$7
        run_id=$8 attempt=$9 lane=${10-migration}
        [[ $archive == /* && $support == /* && $output == /* ]]
        [[ -f $archive && ! -L $archive && -d $support && ! -L $support ]]
        [[ $digest =~ ^[a-f0-9]{64}$ && $manifest =~ ^[a-f0-9]{64}$ ]]
        [[ $commit =~ ^[a-f0-9]{40}$ && $tree =~ ^[a-f0-9]{40}$ ]]
        [[ $run_id =~ ^[1-9][0-9]{0,19}$ && $attempt =~ ^[1-9][0-9]{0,19}$ ]]
        /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C LANG=C \
            /usr/bin/python3 -I -S -B "$processor" artifact-name "$lane" "$commit" >/dev/null
        [[ $(/usr/bin/readlink -f -- "${output%/*}") == "${output%/*}" ]]
        # The exclusive output directory reserves this job's sole native attempt.
        /usr/bin/mkdir -m 0700 -- "$output"
        bridge=$(/usr/bin/mktemp -d -- "${output%/*}/.ctcc-pg3-bridge.XXXXXXXX")
        trap '/usr/bin/rm -f -- "$bridge/proof" "$bridge/diagnostics"; /usr/bin/rmdir -- "$bridge"' EXIT
        namespaces=()
        for ns in net mnt ipc pid uts; do
            namespaces+=("$(/usr/bin/readlink "/proc/self/ns/$ns")")
        done
        if ! /usr/bin/sudo -n /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C LANG=C \
            /usr/bin/unshare --net --mount --ipc --pid --uts --fork --kill-child=SIGKILL --mount-proc --propagation private \
            /usr/bin/bash "$script" _isolated_inner "$archive" "$digest" "$commit" "$tree" "$manifest" \
            "$support" "$run_id" "$attempt" "$lane" "${namespaces[@]}" >"$bridge/proof" 2>"$bridge/diagnostics"; then
            if ! /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C LANG=C \
                /usr/bin/python3 -I -S -B "$processor" worker-status "$bridge/proof" refused >&2 2>/dev/null; then
                printf '%s\n' 'native_pg3_isolated_run_refused_do_not_retry' >&2
            fi
            exit 2
        fi
        [[ ! -s $bridge/diagnostics ]]
        /usr/bin/env -i PATH=/usr/sbin:/usr/bin:/sbin:/bin LC_ALL=C LANG=C \
            /usr/bin/python3 -I -S -B "$processor" publish "$bridge/proof" "$output" \
            "$commit" "$tree" "$digest" "$manifest" "$run_id" "$attempt" "$lane"
        ;;
    *)
        printf '%s\n' 'native_pg3_provision_usage_refused' >&2
        exit 2
        ;;
esac
