#!/usr/bin/env bash
#
# listening-ports.sh — print listening TCP ports (as decimal integers) and
# the name of the process owning each socket, using ONLY the /proc
# filesystem (no ss / netstat / lsof).
#
# Usage:
#   ./listening-ports.sh            # every listening TCP socket
#   ./listening-ports.sh 8080       # only sockets on that port
#   ./listening-ports.sh node       # only processes whose name contains "node"
#
# How it works:
#   1. /proc/net/tcp lists every TCP socket; column 4 (st) == 0A means
#      TCP_LISTEN, and column 2 (local_address) is HEX_IP:HEX_PORT.
#   2. Each row carries the socket's kernel inode (column 10). A process's
#      open sockets appear as /proc/<pid>/fd/N symlinks reading
#      "socket:[<inode>]", so scanning those fd tables maps inode -> pid.
#   3. The process name is /proc/<pid>/comm.
#
# Note: reading /proc/<pid>/fd is only permitted for your own processes,
# so run as root to resolve every owner. IPv6 listeners live in
# /proc/net/tcp6 (same format) if you ever need them.

set -euo pipefail

filter=${1:-}

# --- 1. Build a socket-inode -> pid map from every process's fd table. ---
declare -A inode_to_pid
for fd_dir in /proc/[0-9]*/fd; do
    pid=${fd_dir#/proc/}
    pid=${pid%/fd}
    for link in "$fd_dir"/*; do
        target=$(readlink "$link" 2>/dev/null) || continue
        if [[ $target =~ ^socket:\[([0-9]+)\]$ ]]; then
            inode_to_pid[${BASH_REMATCH[1]}]=$pid
        fi
    done
done

# --- 2. Walk /proc/net/tcp, keep LISTEN rows, decode port, resolve owner. ---
# Columns: sl local_address rem_address st tx:rx tr:when retrnsmt uid timeout inode ...
printf '%-8s %-8s %s\n' "PORT" "PID" "PROCESS"
while read -r _sl local _rem st _txrx _tr _retrnsmt _uid _timeout inode _rest; do
    [[ $st == 0A ]] || continue                      # 0A = TCP_LISTEN

    port=$((16#${local##*:}))                         # hex port -> integer

    pid=${inode_to_pid[$inode]:-}
    if [[ -n $pid ]]; then
        name=$(<"/proc/$pid/comm")
    else
        pid="-"
        name="(unknown)"
    fi

    # Optional filter: all-digits => match port, otherwise => match process name.
    if [[ -n $filter ]]; then
        if [[ $filter =~ ^[0-9]+$ ]]; then
            [[ $port == $filter ]] || continue
        else
            [[ $name == *"$filter"* ]] || continue
        fi
    fi

    printf '%-8d %-8s %s\n' "$port" "$pid" "$name"
done < /proc/net/tcp | sort -k1,1n
