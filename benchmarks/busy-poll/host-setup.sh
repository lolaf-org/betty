#!/usr/bin/env bash
# Prepares a host for the busy poll benchmark and puts it back. Run with sudo on both machines.
#   host-setup.sh apply <nic> <irq cores, comma separated>
#   host-setup.sh restore
#   host-setup.sh status <nic>
# Previous values are kept in /run, which a reboot clears along with the settings themselves.
set -euo pipefail

STATE=/run/betty-busy-poll.state
MAX_WAKEUP_MICROS=10

usage() { grep '^#   ' "$0" | cut -c5- >&2; exit 2; }

require_root() { [ "$(id -u)" = 0 ] || { echo "run with sudo" >&2; exit 1; }; }

set_value() {
    local path=$1 value=$2 previous
    previous=$(cat "$path")
    [ "$previous" = "$value" ] && return
    echo "$path $previous" >> "$STATE"
    echo "$value" > "$path" || echo "WARN could not write $value to $path" >&2
}

eee_enabled() { ethtool --show-eee "$1" 2>/dev/null | grep -q 'EEE status: enabled'; }

apply() {
    local nic=$1 irq state i=0 cores
    IFS=, read -ra cores <<< "$2"
    [ -d "/sys/class/net/$nic/device" ] || { echo "no such adapter: $nic" >&2; exit 1; }
    [ ! -e "$STATE" ] || { echo "already applied, run restore first" >&2; exit 1; }
    : > "$STATE"

    for state in /sys/devices/system/cpu/cpu[0-9]*/cpuidle/state[0-9]*; do
        if [ "$(cat "$state/latency")" -gt "$MAX_WAKEUP_MICROS" ]; then
            set_value "$state/disable" 1
        fi
    done
    for irq in $(ls "/sys/class/net/$nic/device/msi_irqs" | sort -n); do
        [ -d "/proc/irq/$irq" ] || continue
        set_value "/proc/irq/$irq/smp_affinity_list" "${cores[i++ % ${#cores[@]}]}"
    done
    if eee_enabled "$nic"; then
        echo "eee $nic" >> "$STATE"
        ethtool --set-eee "$nic" eee off
    fi
    status "$nic"
}

restore() {
    [ -e "$STATE" ] || { echo "nothing to restore" >&2; exit 1; }
    local path previous
    while read -r path previous; do
        if [ "$path" = eee ]; then
            ethtool --set-eee "$previous" eee on
        else
            echo "$previous" > "$path" || echo "WARN could not restore $path to $previous" >&2
        fi
    done < "$STATE"
    rm "$STATE"
    echo "restored"
}

status() {
    local nic=$1 state irq
    echo "applied: $([ -e "$STATE" ] && echo yes || echo no)"
    echo "link: $(cat "/sys/class/net/$nic/speed") Mb/s, EEE $(eee_enabled "$nic" && echo on || echo off)"
    echo "governor: $(cat /sys/devices/system/cpu/cpu*/cpufreq/scaling_governor | sort -u | xargs)," \
         "preference: $(cat /sys/devices/system/cpu/cpu*/cpufreq/energy_performance_preference 2>/dev/null | sort -u | xargs)"
    for state in /sys/devices/system/cpu/cpu0/cpuidle/state[0-9]*; do
        echo "idle state $(cat "$state/name"): $(cat "$state/latency") us to wake, disabled=$(cat "$state/disable")"
    done
    for irq in $(ls "/sys/class/net/$nic/device/msi_irqs" | sort -n); do
        [ -d "/proc/irq/$irq" ] || continue
        echo "irq $irq on cores $(cat "/proc/irq/$irq/smp_affinity_list")"
    done
}

case "${1:-}" in
    apply) [ $# = 3 ] || usage; require_root; apply "$2" "$3" ;;
    restore) require_root; restore ;;
    status) [ $# = 2 ] || usage; status "$2" ;;
    *) usage ;;
esac
