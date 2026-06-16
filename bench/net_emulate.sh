#!/usr/bin/env bash
# tc/netem helper for the network-condition sensitivity experiment (Part C,
# mirrors streamline Figs. 6-8). Applies controlled link delay / loss / rate on a
# cluster node's default-route NIC, with a remote auto-revert so a bad rule
# self-heals even if the controlling SSH session drops (netem affects ALL egress
# on that NIC, including SSH and Doris, so the TTL guard is mandatory).
#
#   bash bench/net_emulate.sh apply stackie2 100            # +100ms delay
#   bash bench/net_emulate.sh apply stackie2 100 5          # +100ms, 5% loss
#   bash bench/net_emulate.sh apply stackie2 0 0 400        # cap 400mbit, no delay
#   bash bench/net_emulate.sh apply stackie2 100 0 0 90     # TTL 90s auto-revert
#   bash bench/net_emulate.sh clear stackie2
#   bash bench/net_emulate.sh show  stackie2
#
# SAFETY: prefer applying on stackie2/stackie3 while driving the sweep from
# stackie1 (intra-cluster), so the laptop -> stackie1 control path is untouched.
set -uo pipefail

CMD="${1:?usage: net_emulate.sh <apply|clear|show> <node> [delay_ms] [loss_pct] [rate_mbit] [ttl_s]}"
NODE="${2:?node required (e.g. stackie2)}"
DELAY="${3:-0}"; LOSS="${4:-0}"; RATE="${5:-0}"; TTL="${6:-600}"

iface_cmd='ip -o route show default | awk "{print \$5; exit}"'

case "$CMD" in
  apply)
    NETEM="netem"
    [[ "$DELAY" != "0" ]] && NETEM="$NETEM delay ${DELAY}ms"
    [[ "$LOSS"  != "0" ]] && NETEM="$NETEM loss ${LOSS}%"
    [[ "$RATE"  != "0" ]] && NETEM="$NETEM rate ${RATE}mbit"
    [[ "$NETEM" == "netem" ]] && { echo "nothing to apply (delay/loss/rate all 0)"; exit 1; }
    ssh -o ConnectTimeout=8 "$NODE" "bash -s" <<EOF
set -e
IFACE=\$($iface_cmd)
sudo tc qdisc replace dev \$IFACE root $NETEM
# auto-revert guard: survives SSH drop
sudo nohup bash -c 'sleep $TTL; tc qdisc del dev '\$IFACE' root 2>/dev/null' >/dev/null 2>&1 &
echo "[$NODE] applied on \$IFACE: $NETEM (auto-revert in ${TTL}s)"
EOF
    ;;
  clear)
    ssh -o ConnectTimeout=8 "$NODE" "bash -s" <<EOF
IFACE=\$($iface_cmd)
sudo tc qdisc del dev \$IFACE root 2>/dev/null && echo "[$NODE] cleared netem on \$IFACE" || echo "[$NODE] no netem qdisc to clear"
EOF
    ;;
  show)
    ssh -o ConnectTimeout=8 "$NODE" "bash -s" <<EOF
IFACE=\$($iface_cmd)
echo "[$NODE] \$IFACE:"; tc qdisc show dev \$IFACE
EOF
    ;;
  *) echo "unknown command: $CMD"; exit 1 ;;
esac
