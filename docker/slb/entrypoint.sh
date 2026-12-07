#!/bin/sh
set -eu

SLB_MODE="${SLB_MODE:-drop}"
SLB_IP="${SLB_IP:-172.28.0.100}"
SUBNET="${SUBNET:-172.28.0.0/24}"
HOST1_IP="${HOST1_IP:-172.28.0.11}"
HOST2_IP="${HOST2_IP:-172.28.0.12}"
HOST3_IP="${HOST3_IP:-172.28.0.13}"

echo "[SLB] Configuring mode=${SLB_MODE}, vip=${SLB_IP}, subnet=${SUBNET}"
iptables --version

# Disable ICMP redirects so forwarded traffic stays on SLB path cleanly.
sysctl -w net.ipv4.ip_forward=1 >/dev/null 2>&1 || true
sysctl -w net.ipv4.conf.all.send_redirects=0 >/dev/null 2>&1 || true
sysctl -w net.ipv4.conf.default.send_redirects=0 >/dev/null 2>&1 || true
sysctl -w net.ipv4.conf.eth0.send_redirects=0 >/dev/null 2>&1 || true

# Flush existing rules.
iptables -F
iptables -t nat -F
iptables -P INPUT ACCEPT
iptables -P OUTPUT ACCEPT
iptables -P FORWARD ACCEPT

add_mapping() {
    port="$1"
    backend="$2"
    case "$SLB_MODE" in
        drop)
            # Forward cross-host traffic via DNAT; silently DROP same-host hairpin traffic.
            iptables -t nat -A PREROUTING -d "$SLB_IP" -p tcp --dport "$port" ! -s "$backend" \
                -j DNAT --to-destination "${backend}:${port}"
            iptables -A INPUT -d "$SLB_IP" -p tcp --dport "$port" -s "$backend" -j DROP
            ;;
        rst)
            # Forward cross-host traffic via DNAT; immediately REJECT (TCP RST) same-host hairpin traffic.
            iptables -t nat -A PREROUTING -d "$SLB_IP" -p tcp --dport "$port" ! -s "$backend" \
                -j DNAT --to-destination "${backend}:${port}"
            iptables -A INPUT -d "$SLB_IP" -p tcp --dport "$port" -s "$backend" \
                -j REJECT --reject-with tcp-reset
            ;;
        hairpin_ok)
            # Forward ALL traffic including same-host hairpin traffic (SNAT/MASQUERADE enables loopback).
            iptables -t nat -A PREROUTING -d "$SLB_IP" -p tcp --dport "$port" \
                -j DNAT --to-destination "${backend}:${port}"
            ;;
        *)
            echo "[SLB] ERROR: unknown SLB_MODE=${SLB_MODE}" >&2
            exit 1
            ;;
    esac
}

# Host 1: 6381 (M1), 6382 (S1)
for p in 6381 16381 6382 16382; do
    add_mapping "$p" "$HOST1_IP"
done

# Host 2: 6383 (M2), 6384 (S2)
for p in 6383 16383 6384 16384; do
    add_mapping "$p" "$HOST2_IP"
done

# Host 3: 6385 (M3), 6386 (S3)
for p in 6385 16385 6386 16386; do
    add_mapping "$p" "$HOST3_IP"
done

# Full-NAT (SNAT/MASQUERADE) so backend return traffic flows back through SLB.
iptables -t nat -A POSTROUTING -d "$SUBNET" -j MASQUERADE

echo "[SLB] NAT table:"
iptables -t nat -L -n -v
echo "[SLB] Filter table:"
iptables -L -n -v
echo "[SLB] Ready."

exec sleep infinity
