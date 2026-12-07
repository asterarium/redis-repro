#!/usr/bin/env python3
"""
Redis Cluster SLB No-Hairpin Failover & Recovery Reproduction Harness.

Simulates a 3-host, 3-master + 3-slave Redis Cluster behind an L4 SLB that does
not support hairpinning (same-host loopback via VIP):
  - Host 1 (172.28.0.11): 6381 (M1, slots 0..5460),     6382 (S -> 6385)
  - Host 2 (172.28.0.12): 6383 (M2, slots 5461..10922), 6384 (S -> 6381)
  - Host 3 (172.28.0.13): 6385 (M3, slots 10923..16383),6386 (S -> 6383)
  - SLB    (172.28.0.100): forwards 6381..6386 & 16381..16386
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

NETWORK_NAME = "redis-repro-net"
SUBNET = "172.28.0.0/24"
SLB_IP = "172.28.0.100"
CTL_IP = "172.28.0.200"
SLB_IMAGE = "redis-repro-slb:latest"
AUTH_PASS = "repro-test-password"


@dataclass(frozen=True)
class NodeSpec:
    port: int
    bus_port: int
    tls_port: int
    host_name: str
    host_ip: str
    initial_role: str  # "master" or "slave"
    slot_range: tuple[int, int] | None
    master_port: int | None
    same_host_peer: int

    @property
    def container_name(self) -> str:
        return f"redis-{self.port}"


HOSTS = {
    "host1": "172.28.0.11",
    "host2": "172.28.0.12",
    "host3": "172.28.0.13",
}

NODES: dict[int, NodeSpec] = {
    6381: NodeSpec(6381, 16381, 7381, "host1", HOSTS["host1"], "master", (0, 5460), None, 6382),
    6382: NodeSpec(6382, 16382, 7382, "host1", HOSTS["host1"], "slave", None, 6385, 6381),
    6383: NodeSpec(6383, 16383, 7383, "host2", HOSTS["host2"], "master", (5461, 10922), None, 6384),
    6384: NodeSpec(6384, 16384, 7384, "host2", HOSTS["host2"], "slave", None, 6381, 6383),
    6385: NodeSpec(6385, 16385, 7385, "host3", HOSTS["host3"], "master", (10923, 16383), None, 6386),
    6386: NodeSpec(6386, 16386, 7386, "host3", HOSTS["host3"], "slave", None, 6383, 6385),
}

ALL_PORTS = sorted(NODES.keys())
MASTER_PORTS = [6381, 6383, 6385]
SLAVE_PORTS = [6382, 6384, 6386]

LOG_PATTERNS = re.compile(
    r"Starting a failover election|"
    r"Currently unable to failover|"
    r"Failover auth granted|"
    r"Failover election won|"
    r"Cluster state changed|"
    r"Marking node .* as failing|"
    r"Clear FAIL state|"
    r"Configuration updated|"
    r"Connecting to MASTER|"
    r"Connection with master lost|"
    r"Successful partial resynchronization|"
    r"MASTER <-> REPLICA sync: Finished"
)


def log(msg: str) -> None:
    ts = time.strftime("%H:%M:%S")
    print(f"[{ts}] {msg}", flush=True)


def run_cmd(
    cmd: list[str],
    *,
    check: bool = True,
    timeout: float = 60.0,
    capture: bool = True,
) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        cmd,
        check=check,
        timeout=timeout,
        text=True,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if capture else None,
    )


class ReproHarness:
    def __init__(
        self,
        *,
        redis_image: str,
        slb_mode: str,
        node_timeout_ms: int,
        output_dir: Path,
        repo_root: Path,
    ) -> None:
        self.redis_image = redis_image
        self.slb_mode = slb_mode  # "drop", "rst", "hairpin_ok", "direct_ip"
        self.node_timeout_ms = node_timeout_ms
        self.output_dir = output_dir.resolve()
        self.repo_root = repo_root.resolve()
        self.work_root = self.output_dir / "work"
        self.logs_root = self.output_dir / "logs"
        self.work_root.mkdir(parents=True, exist_ok=True)
        self.logs_root.mkdir(parents=True, exist_ok=True)

        self.t_timeout = node_timeout_ms / 1000.0
        # Wait windows derived from Redis cluster constants:
        #   CLUSTER_FAIL_UNDO_TIME_MULT = 2, CLUSTER_FAIL_UNDO_TIME_ADD = 10s
        self.t_pfail_wait = self.t_timeout * 2.0 + 3.0
        self.t_fail_wait = self.t_timeout * 3.0 + 4.0
        self.t_fail_undo_wait = self.t_timeout * 2.0 + 16.0

        self.node_ids: dict[int, str] = {}
        self.id_to_port: dict[str, int] = {}
        self.redis_version_actual: str = "unknown"
        self.redis_version_tuple: tuple[int, ...] = (0, 0, 0)
        self.current_scenario_dir: Path | None = None

    def ensure_images(self) -> None:
        log(f"Building SLB image {SLB_IMAGE} ...")
        run_cmd(
            ["docker", "build", "-t", SLB_IMAGE, str(self.repo_root / "docker" / "slb")],
            timeout=180.0,
        )
        log(f"Pulling Redis image {self.redis_image} ...")
        run_cmd(["docker", "pull", self.redis_image], timeout=180.0)
        ver_res = run_cmd(
            ["docker", "run", "--rm", "--entrypoint", "redis-server", self.redis_image, "--version"],
            timeout=30.0,
        )
        m = re.search(r"v=(\d+)\.(\d+)\.(\d+)", ver_res.stdout)
        if m:
            self.redis_version_tuple = tuple(int(g) for g in m.groups())
            self.redis_version_actual = ".".join(m.groups())
            log(f"Detected Redis version: {self.redis_version_actual}")

    def cleanup_docker(self) -> None:
        containers = [
            *[NODES[p].container_name for p in ALL_PORTS],
            "redis-ctl",
            "slb",
            *HOSTS.keys(),
        ]
        run_cmd(["docker", "rm", "-f", *containers], check=False, timeout=60.0)
        run_cmd(["docker", "network", "rm", NETWORK_NAME], check=False, timeout=30.0)

    def setup_infra(self, scenario_name: str, slb_container_mode: str) -> Path:
        self.cleanup_docker()
        self.node_ids.clear()
        self.id_to_port.clear()

        scenario_dir = self.work_root / scenario_name
        if scenario_dir.exists():
            shutil.rmtree(scenario_dir, ignore_errors=True)
        scenario_dir.mkdir(parents=True, exist_ok=True)
        self.current_scenario_dir = scenario_dir

        run_cmd(
            ["docker", "network", "create", "--subnet", SUBNET, NETWORK_NAME],
            timeout=30.0,
        )

        # Start host network namespace containers (host1/host2/host3).
        for host_name, host_ip in HOSTS.items():
            run_cmd(
                [
                    "docker",
                    "run",
                    "-d",
                    "--name",
                    host_name,
                    "--network",
                    NETWORK_NAME,
                    "--ip",
                    host_ip,
                    "--entrypoint",
                    "sleep",
                    SLB_IMAGE,
                    "infinity",
                ],
                timeout=30.0,
            )

        # Start SLB container with iptables rules.
        run_cmd(
            [
                "docker",
                "run",
                "-d",
                "--name",
                "slb",
                "--network",
                NETWORK_NAME,
                "--ip",
                SLB_IP,
                "--cap-add",
                "NET_ADMIN",
                "--sysctl",
                "net.ipv4.ip_forward=1",
                "--sysctl",
                "net.ipv4.conf.all.send_redirects=0",
                "--sysctl",
                "net.ipv4.conf.default.send_redirects=0",
                "-e",
                f"SLB_MODE={slb_container_mode}",
                "-e",
                f"SLB_IP={SLB_IP}",
                "-e",
                f"SUBNET={SUBNET}",
                "-e",
                f"HOST1_IP={HOSTS['host1']}",
                "-e",
                f"HOST2_IP={HOSTS['host2']}",
                "-e",
                f"HOST3_IP={HOSTS['host3']}",
                SLB_IMAGE,
            ],
            timeout=30.0,
        )

        # Wait briefly for SLB iptables script to finish.
        for _ in range(30):
            res = run_cmd(["docker", "logs", "slb"], check=False)
            if "[SLB] Ready." in res.stdout:
                break
            time.sleep(0.2)
        else:
            slb_logs = run_cmd(["docker", "logs", "slb"], check=False)
            raise RuntimeError(f"SLB did not become ready:\n{slb_logs.stdout}\n{slb_logs.stderr}")

        # Start external controller container for redis-cli commands.
        run_cmd(
            [
                "docker",
                "run",
                "-d",
                "--name",
                "redis-ctl",
                "--network",
                NETWORK_NAME,
                "--ip",
                CTL_IP,
                "--entrypoint",
                "sleep",
                self.redis_image,
                "infinity",
            ],
            timeout=30.0,
        )
        return scenario_dir

    def write_redis_conf(
        self,
        scenario_dir: Path,
        port: int,
        *,
        announce_ip: str | None,
        include_announce_ports: bool = True,
    ) -> tuple[Path, Path]:
        spec = NODES[port]
        conf_dir = scenario_dir / "conf" / str(port)
        data_dir = scenario_dir / "data" / str(port)
        conf_dir.mkdir(parents=True, exist_ok=True)
        data_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(conf_dir, 0o777)
        os.chmod(data_dir, 0o777)

        lines = [
            "bind 0.0.0.0",
            "protected-mode yes",
            f"port {spec.port}",
            "tcp-backlog 511",
            "timeout 0",
            "tcp-keepalive 300",
            "daemonize no",
            "loglevel notice",
            'logfile ""',
            "databases 16",
            "always-show-logo no",
            "stop-writes-on-bgsave-error yes",
            "rdbcompression yes",
            "rdbchecksum yes",
            f"dbfilename dump_{spec.port}.rdb",
            "dir /data",
            f"masterauth {AUTH_PASS}",
            f"requirepass {AUTH_PASS}",
            "replica-serve-stale-data yes",
            "replica-read-only yes",
            "repl-diskless-sync yes",
            "repl-diskless-sync-delay 1",
            "repl-diskless-sync-max-replicas 0",
            "repl-diskless-load disabled",
            "repl-disable-tcp-nodelay no",
            "replica-priority 100",
            f"replica-announce-ip {spec.host_ip}",
            f"replica-announce-port {spec.port}",
            "appendonly no",
            "cluster-enabled yes",
            f"cluster-config-file nodes-{spec.port}.conf",
            f"cluster-node-timeout {self.node_timeout_ms}",
        ]
        # Redis 8.12+ enforces cluster-bus-port-protected-mode when tls-cluster is disabled.
        if self.redis_version_tuple >= (8, 12, 0):
            lines.append("cluster-bus-port-protected-mode no")
        if announce_ip:
            lines.append(f"cluster-announce-ip {announce_ip}")
            if include_announce_ports:
                lines.append(f"cluster-announce-port {spec.port}")
                lines.append(f"cluster-announce-bus-port {spec.bus_port}")
                lines.append(f"cluster-announce-tls-port {spec.tls_port}")

        conf_path = conf_dir / "redis.conf"
        conf_path.write_text("\n".join(lines) + "\n", encoding="utf-8")
        os.chmod(conf_path, 0o666)
        return conf_dir, data_dir

    def start_redis_node(self, scenario_dir: Path, port: int, *, announce_ip: str | None) -> None:
        spec = NODES[port]
        conf_dir, data_dir = self.write_redis_conf(scenario_dir, port, announce_ip=announce_ip)
        run_cmd(["docker", "rm", "-f", spec.container_name], check=False)
        cmd = [
            "docker",
            "run",
            "-d",
            "--name",
            spec.container_name,
            "--network",
            f"container:{spec.host_name}",
        ]
        if hasattr(os, "getuid") and hasattr(os, "getgid"):
            cmd.extend(["--user", f"{os.getuid()}:{os.getgid()}"])
        cmd.extend(
            [
                "-v",
                f"{conf_dir}:/etc/redis:ro",
                "-v",
                f"{data_dir}:/data",
                "--entrypoint",
                "redis-server",
                self.redis_image,
                "/etc/redis/redis.conf",
            ]
        )
        run_cmd(cmd, timeout=30.0)

    def stop_node(self, port: int, *, kill: bool = False) -> None:
        action = "kill" if kill else "stop"
        args = ["docker", action]
        if not kill:
            args += ["-t", "2"]
        args.append(NODES[port].container_name)
        run_cmd(args, check=False, timeout=30.0)

    def start_existing_node(self, port: int) -> None:
        run_cmd(["docker", "start", NODES[port].container_name], timeout=30.0)

    def restart_node(self, port: int) -> None:
        run_cmd(["docker", "restart", "-t", "2", NODES[port].container_name], timeout=30.0)

    def redis_cli(
        self,
        host: str,
        port: int,
        *args: str,
        cluster: bool = False,
        check: bool = True,
        timeout: float = 10.0,
    ) -> subprocess.CompletedProcess[str]:
        cmd = [
            "docker",
            "exec",
            "redis-ctl",
            "redis-cli",
            "-h",
            host,
            "-p",
            str(port),
            "-a",
            AUTH_PASS,
            "--no-auth-warning",
        ]
        if cluster:
            cmd.append("-c")
        cmd.extend(args)
        return run_cmd(cmd, check=check, timeout=timeout)

    def wait_node_ready(self, port: int, timeout: float = 20.0) -> None:
        spec = NODES[port]
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            res = self.redis_cli(spec.host_ip, spec.port, "PING", check=False, timeout=3.0)
            if res.returncode == 0 and res.stdout.strip() == "PONG":
                return
            time.sleep(0.3)
        logs = run_cmd(["docker", "logs", spec.container_name], check=False)
        raise RuntimeError(
            f"Node {port} did not become ready within {timeout}s.\n"
            f"stdout:\n{logs.stdout}\nstderr:\n{logs.stderr}"
        )

    def self_check_slb(self, expected_mode: str) -> dict[str, Any]:
        """Verify cross-host SLB forwarding works and same-host hairpin matches SLB_MODE."""
        # Cross-host: host1 -> SLB:6383 (host2) MUST succeed
        t0 = time.monotonic()
        cross = run_cmd(
            ["docker", "exec", "host1", "nc", "-z", "-v", "-w", "2", SLB_IP, "6383"],
            check=False,
            timeout=10.0,
        )
        cross_ms = round((time.monotonic() - t0) * 1000, 1)

        # Same-host: host1 -> SLB:6381 (host1)
        t1 = time.monotonic()
        same = run_cmd(
            ["docker", "exec", "host1", "nc", "-z", "-v", "-w", "2", SLB_IP, "6381"],
            check=False,
            timeout=10.0,
        )
        same_ms = round((time.monotonic() - t1) * 1000, 1)

        # External client: redis-ctl -> SLB:6381 MUST succeed
        ext = self.redis_cli(SLB_IP, 6381, "PING", check=False, timeout=5.0)

        result = {
            "mode": expected_mode,
            "cross_host_ok": cross.returncode == 0,
            "cross_host_ms": cross_ms,
            "same_host_ok": same.returncode == 0,
            "same_host_ms": same_ms,
            "same_host_stderr": same.stderr.strip(),
            "external_client_ok": ext.returncode == 0 and ext.stdout.strip() == "PONG",
        }
        log(f"SLB self-check ({expected_mode}): {json.dumps(result)}")

        if not result["cross_host_ok"]:
            raise RuntimeError(f"SLB self-check failed: cross-host forwarding broken: {result}")
        if not result["external_client_ok"]:
            raise RuntimeError(f"SLB self-check failed: external client cannot reach SLB: {result}")
        if expected_mode == "drop" and (result["same_host_ok"] or same_ms < 1500):
            raise RuntimeError(f"SLB self-check failed: expected same-host DROP timeout, got: {result}")
        if expected_mode == "rst" and (result["same_host_ok"] or same_ms >= 1500):
            raise RuntimeError(f"SLB self-check failed: expected same-host fast RST, got: {result}")
        if expected_mode == "hairpin_ok" and not result["same_host_ok"]:
            raise RuntimeError(f"SLB self-check failed: expected hairpin_ok to succeed, got: {result}")
        return result

    def detect_redis_version(self) -> str:
        res = self.redis_cli(NODES[6381].host_ip, 6381, "INFO", "server", check=False)
        for line in res.stdout.splitlines():
            if line.startswith("redis_version:"):
                self.redis_version_actual = line.split(":", 1)[1].strip()
                return self.redis_version_actual
        return self.redis_version_actual

    def bootstrap_cluster(
        self,
        scenario_dir: Path,
        *,
        announce_mode: str,  # "slb" | "real_ip" | "direct_ip"
        write_keys: bool = True,
        require_all_ok: bool = True,
    ) -> dict[str, Any]:
        for port in ALL_PORTS:
            spec = NODES[port]
            if announce_mode == "slb":
                ann_ip: str | None = SLB_IP
            elif announce_mode == "direct_ip":
                ann_ip = spec.host_ip
            else:
                ann_ip = None
            self.start_redis_node(scenario_dir, port, announce_ip=ann_ip)

        for port in ALL_PORTS:
            self.wait_node_ready(port)

        self.detect_redis_version()

        # Verify SLB network behavior right after nodes are listening.
        slb_check_mode = "hairpin_ok" if self.slb_mode == "direct_ip" else self.slb_mode
        slb_check = self.self_check_slb(slb_check_mode)

        # Record node IDs and set deterministic config epochs + slots.
        for idx, port in enumerate(ALL_PORTS, start=1):
            spec = NODES[port]
            nid = self.redis_cli(spec.host_ip, port, "CLUSTER", "MYID").stdout.strip()
            self.node_ids[port] = nid
            self.id_to_port[nid] = port
            self.redis_cli(spec.host_ip, port, "CLUSTER", "SET-CONFIG-EPOCH", str(idx))
            if spec.slot_range is not None:
                start_slot, end_slot = spec.slot_range
                self.redis_cli(
                    spec.host_ip,
                    port,
                    "CLUSTER",
                    "ADDSLOTSRANGE",
                    str(start_slot),
                    str(end_slot),
                )

        # Use strictly cross-host MEET targets so cluster joins cleanly even when hairpin is blocked.
        def target_addr(target_port: int) -> tuple[str, str]:
            ip = SLB_IP if announce_mode == "slb" else NODES[target_port].host_ip
            return ip, str(target_port)

        meet_pairs = [
            (6381, 6383),
            (6381, 6385),
            (6383, 6385),
            (6382, 6385),
            (6382, 6383),
            (6384, 6381),
            (6384, 6385),
            (6386, 6383),
            (6386, 6381),
        ]
        for src_port, dst_port in meet_pairs:
            src = NODES[src_port]
            dst_ip, dst_p = target_addr(dst_port)
            self.redis_cli(src.host_ip, src.port, "CLUSTER", "MEET", dst_ip, dst_p)

        # Wait until all 6 nodes know all 6 peers.
        deadline = time.monotonic() + 25.0
        while time.monotonic() < deadline:
            all_known = True
            for port in ALL_PORTS:
                info = self.get_cluster_info(port)
                if int(info.get("cluster_known_nodes", "0")) < 6:
                    all_known = False
                    break
            if all_known:
                break
            time.sleep(0.5)
        else:
            raise RuntimeError("Cluster nodes did not converge to 6 known nodes during bootstrap")

        # Configure exact cross-host replication pairing: 6382->6385, 6384->6381, 6386->6383.
        for port in SLAVE_PORTS:
            spec = NODES[port]
            assert spec.master_port is not None
            master_id = self.node_ids[spec.master_port]
            self.redis_cli(spec.host_ip, spec.port, "CLUSTER", "REPLICATE", master_id)

        # Wait until cluster converges: in direct SLB mode without hairpin, slaves cannot
        # receive myslots bitmaps directly from their same-host master, so allow require_all_ok=False.
        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            masters_ok = all(self.get_cluster_info(p).get("cluster_state") == "ok" for p in MASTER_PORTS)
            all_ok = all(self.get_cluster_info(p).get("cluster_state") == "ok" for p in ALL_PORTS)
            repl_ok = all(self.get_repl_info(p).get("master_link_status") == "up" for p in SLAVE_PORTS)
            if repl_ok and (all_ok if require_all_ok else masters_ok):
                break
            time.sleep(0.5)
        else:
            snap = self.snapshot_cluster("bootstrap_timeout")
            raise RuntimeError(f"Cluster did not become ready:\n{json.dumps(snap, indent=2)}")

        if write_keys:
            client_host = SLB_IP if announce_mode == "slb" else NODES[6381].host_ip
            for i in range(30):
                self.redis_cli(
                    client_host,
                    6381,
                    "SET",
                    f"repro:key:{i}",
                    f"value-{i}",
                    cluster=True,
                )
            time.sleep(2.0)

        return slb_check

    def bootstrap_production_slb_cluster(self, scenario_dir: Path) -> dict[str, Any]:
        """Reproduce production cluster state: build with real IPs first (all 16384 slots saved
        into nodes-*.conf), then switch cluster-announce-ip to SLB VIP and ensure all peers in
        nodes-*.conf use SLB VIP before starting the test scenario."""
        slb_check = self.bootstrap_cluster(scenario_dir, announce_mode="real_ip", write_keys=True)
        time.sleep(2.0)

        log("Switching all 6 configs to cluster-announce-ip=SLB and restarting (preserving slots in nodes.conf) ...")
        for port in ALL_PORTS:
            self.stop_node(port)
        for port in ALL_PORTS:
            self.write_redis_conf(scenario_dir, port, announce_ip=SLB_IP)
            # Normalize peer IPs in persisted nodes-*.conf to SLB_IP so S3-S6 deterministically
            # start in the pure SLB-announced state without a real-IP migration timing race.
            conf_file = scenario_dir / "data" / str(port) / f"nodes-{port}.conf"
            if conf_file.exists():
                content = conf_file.read_text(encoding="utf-8")
                for host_ip in HOSTS.values():
                    content = content.replace(f" {host_ip}:", f" {SLB_IP}:")
                tmp_file = conf_file.with_suffix(".conf.tmp")
                tmp_file.write_text(content, encoding="utf-8")
                os.chmod(tmp_file, 0o666)
                tmp_file.replace(conf_file)
        for port in ALL_PORTS:
            self.start_existing_node(port)
        for port in ALL_PORTS:
            self.wait_node_ready(port)

        deadline = time.monotonic() + 30.0
        while time.monotonic() < deadline:
            states_ok = all(self.get_cluster_info(p).get("cluster_state") == "ok" for p in ALL_PORTS)
            repl_ok = all(self.get_repl_info(p).get("master_link_status") == "up" for p in SLAVE_PORTS)
            if states_ok and repl_ok:
                break
            time.sleep(0.5)
        else:
            snap = self.snapshot_cluster("slb_switch_timeout")
            raise RuntimeError(f"Cluster did not recover after SLB announce switch:\n{json.dumps(snap, indent=2)}")

        return slb_check

    def get_cluster_info(self, port: int) -> dict[str, str]:
        spec = NODES[port]
        res = self.redis_cli(spec.host_ip, port, "CLUSTER", "INFO", check=False, timeout=4.0)
        if res.returncode != 0:
            return {"_unreachable": "true", "cluster_state": "down"}
        out: dict[str, str] = {}
        for line in res.stdout.splitlines():
            if ":" in line:
                k, v = line.split(":", 1)
                out[k.strip()] = v.strip()
        return out

    def get_repl_info(self, port: int) -> dict[str, str]:
        spec = NODES[port]
        res = self.redis_cli(spec.host_ip, port, "INFO", "replication", check=False, timeout=4.0)
        if res.returncode != 0:
            return {"_unreachable": "true"}
        out: dict[str, str] = {}
        for line in res.stdout.splitlines():
            if ":" in line and not line.startswith("#"):
                k, v = line.split(":", 1)
                out[k.strip()] = v.strip()
        return out

    def get_cluster_nodes(self, port: int) -> dict[int, dict[str, Any]]:
        spec = NODES[port]
        res = self.redis_cli(spec.host_ip, port, "CLUSTER", "NODES", check=False, timeout=4.0)
        if res.returncode != 0:
            return {}
        parsed: dict[int, dict[str, Any]] = {}
        for line in res.stdout.splitlines():
            line = line.strip()
            if not line:
                continue
            parts = line.split()
            if len(parts) < 8:
                continue
            nid, addr, flags_str, master_id, _ping_sent, _pong_recv, epoch, link_state = parts[:8]
            slots = parts[8:]
            flags = [f for f in flags_str.split(",") if f]
            peer_port = self.id_to_port.get(nid)
            if peer_port is None:
                # Fallback parse from addr like 172.28.0.100:6385@16385,
                host_port = addr.split(",")[0].split("@")[0]
                if ":" in host_port:
                    try:
                        peer_port = int(host_port.rsplit(":", 1)[1])
                    except ValueError:
                        continue
                else:
                    continue
            parsed[peer_port] = {
                "id": nid,
                "addr": addr,
                "flags": flags,
                "has_fail": "fail" in flags,
                "has_pfail": "fail?" in flags,
                "role": "master" if "master" in flags else ("slave" if "slave" in flags else "unknown"),
                "master_id": master_id,
                "epoch": epoch,
                "link_state": link_state,
                "slots": slots,
            }
        return parsed

    def get_filtered_logs(self, port: int) -> list[str]:
        res = run_cmd(["docker", "logs", NODES[port].container_name], check=False, timeout=15.0)
        combined = (res.stdout + "\n" + res.stderr).splitlines()
        return [ln for ln in combined if LOG_PATTERNS.search(ln)]

    def read_nodes_conf_line(self, port: int, target_port: int) -> str | None:
        if self.current_scenario_dir is None:
            return None
        conf_file = self.current_scenario_dir / "data" / str(port) / f"nodes-{port}.conf"
        if not conf_file.exists():
            return None
        target_id = self.node_ids.get(target_port)
        if not target_id:
            return None
        for line in conf_file.read_text(encoding="utf-8", errors="replace").splitlines():
            if line.startswith(target_id + " "):
                return line.strip()
        return None

    def snapshot_cluster(self, label: str) -> dict[str, Any]:
        cluster_states: dict[str, str] = {}
        nodes_view: dict[str, dict[str, Any]] = {}
        same_host_pfail: list[str] = []
        same_host_fail: list[str] = []
        same_host_disconnected: list[str] = []
        cross_host_issues: list[str] = []

        for port in ALL_PORTS:
            info = self.get_cluster_info(port)
            cluster_states[str(port)] = info.get("cluster_state", "unknown")
            view = self.get_cluster_nodes(port)
            if not view:
                nodes_view[str(port)] = {"reachable": False}
                continue

            peer_summary = {}
            same_peer = NODES[port].same_host_peer
            for p, pdata in sorted(view.items()):
                peer_summary[str(p)] = {
                    "addr": pdata["addr"],
                    "flags": pdata["flags"],
                    "has_fail": pdata["has_fail"],
                    "has_pfail": pdata["has_pfail"],
                    "role": pdata["role"],
                    "link_state": pdata["link_state"],
                    "slots": pdata["slots"],
                }
                if p == port:
                    continue
                pair = f"{port}->{p}"
                if p == same_peer:
                    if pdata["has_pfail"]:
                        same_host_pfail.append(pair)
                    if pdata["has_fail"]:
                        same_host_fail.append(pair)
                    if pdata["link_state"] != "connected":
                        same_host_disconnected.append(pair)
                else:
                    if pdata["has_fail"] or pdata["has_pfail"] or pdata["link_state"] != "connected":
                        cross_host_issues.append(
                            f"{pair}({','.join(pdata['flags'])}/{pdata['link_state']})"
                        )

            nodes_view[str(port)] = {
                "reachable": True,
                "cluster_state": info.get("cluster_state", "unknown"),
                "cluster_slots_ok": info.get("cluster_slots_ok", ""),
                "cluster_slots_fail": info.get("cluster_slots_fail", ""),
                "cluster_current_epoch": info.get("cluster_current_epoch", ""),
                "peers": peer_summary,
            }

        v6386 = nodes_view.get("6386", {}).get("peers", {}).get("6385")
        v6382_self = nodes_view.get("6382", {}).get("peers", {}).get("6382")
        v6385_self = nodes_view.get("6385", {}).get("peers", {}).get("6385")

        snap = {
            "label": label,
            "cluster_states": cluster_states,
            "all_ok": all(s == "ok" for s in cluster_states.values()),
            "n6382_role": v6382_self["role"] if v6382_self else "down",
            "n6382_slots": v6382_self["slots"] if v6382_self else [],
            "n6385_role": v6385_self["role"] if v6385_self else "down",
            "n6386_cluster_state": cluster_states.get("6386", "down"),
            "n6386_view_of_6385": v6386,
            "nodes_6386_conf_6385_line": self.read_nodes_conf_line(6386, 6385),
            "same_host_pfail": same_host_pfail,
            "same_host_fail": same_host_fail,
            "same_host_disconnected": same_host_disconnected,
            "cross_host_issues": cross_host_issues,
            "nodes_view": nodes_view,
        }
        log(
            f"Snapshot [{label}]: states={cluster_states} "
            f"6382_role={snap['n6382_role']} "
            f"6386->6385={v6386['flags'] if v6386 else 'N/A'}/{v6386['link_state'] if v6386 else 'N/A'} "
            f"same_host_fail={same_host_fail} same_host_pfail={same_host_pfail}"
        )
        return snap

    def save_scenario_logs(self, scenario_name: str) -> None:
        dest = self.logs_root / scenario_name
        dest.mkdir(parents=True, exist_ok=True)
        for port in ALL_PORTS:
            res = run_cmd(["docker", "logs", NODES[port].container_name], check=False, timeout=15.0)
            (dest / f"redis-{port}.log").write_text(res.stdout + res.stderr, encoding="utf-8")
            if self.current_scenario_dir is not None:
                conf = self.current_scenario_dir / "data" / str(port) / f"nodes-{port}.conf"
                if conf.exists():
                    shutil.copy2(conf, dest / f"nodes-{port}.conf")
        slb_res = run_cmd(["docker", "logs", "slb"], check=False, timeout=10.0)
        (dest / "slb.log").write_text(slb_res.stdout + slb_res.stderr, encoding="utf-8")

    # ------------------------------------------------------------------
    # Scenarios
    # ------------------------------------------------------------------

    def run_s1_direct_slb_baseline(self) -> dict[str, Any]:
        name = "S1_direct_slb_baseline"
        log(f"=== Running {name} (redis={self.redis_image}, slb_mode={self.slb_mode}) ===")
        sdir = self.setup_infra(name, self.slb_mode)
        try:
            slb_check = self.bootstrap_cluster(
                sdir,
                announce_mode="slb",
                write_keys=False,
                require_all_ok=False,
            )
            log(f"Waiting {self.t_pfail_wait:.1f}s for PFAIL stabilization ...")
            time.sleep(self.t_pfail_wait)
            snap = self.snapshot_cluster("after_pfail_window")
            slaves_slots = {
                str(p): snap["nodes_view"].get(str(p), {}).get("cluster_slots_ok", "?")
                for p in SLAVE_PORTS
            }
            return {
                "scenario": name,
                "slb_check": slb_check,
                "checkpoints": {"baseline": snap},
                "summary": {
                    "masters_cluster_ok": all(snap["cluster_states"][str(p)] == "ok" for p in MASTER_PORTS),
                    "slaves_cluster_ok": all(snap["cluster_states"][str(p)] == "ok" for p in SLAVE_PORTS),
                    "slaves_slots_ok": slaves_slots,
                    "same_host_pfail_count": len(snap["same_host_pfail"]),
                    "same_host_fail_count": len(snap["same_host_fail"]),
                    "n6386_view_of_6385_flags": (snap["n6386_view_of_6385"] or {}).get("flags", []),
                },
            }
        finally:
            self.save_scenario_logs(name)
            self.cleanup_docker()

    def run_s2_real_ip_then_switch_slb(self) -> dict[str, Any]:
        name = "S2_real_ip_then_switch_slb"
        log(f"=== Running {name} (redis={self.redis_image}, slb_mode={self.slb_mode}) ===")
        sdir = self.setup_infra(name, self.slb_mode)
        try:
            slb_check = self.bootstrap_cluster(sdir, announce_mode="real_ip")
            time.sleep(3.0)
            snap_before = self.snapshot_cluster("real_ip_healthy")

            # Rewrite configs to announce SLB VIP and restart all 6 nodes (preserving nodes.conf).
            log("Switching all 6 configs to cluster-announce-ip=SLB and restarting (keeping nodes.conf) ...")
            for port in ALL_PORTS:
                self.write_redis_conf(sdir, port, announce_ip=SLB_IP)
            for port in ALL_PORTS:
                self.restart_node(port)
            for port in ALL_PORTS:
                self.wait_node_ready(port)

            log(f"Waiting {self.t_pfail_wait:.1f}s after SLB announce switch ...")
            time.sleep(self.t_pfail_wait)
            snap_switched = self.snapshot_cluster("after_switch_to_slb")

            # Stop master 6385 to see whether failover still fails after real-IP -> SLB migration.
            log(f"Stopping master 6385 for {self.t_fail_wait:.1f}s ...")
            self.stop_node(6385)
            time.sleep(self.t_fail_wait)
            snap_outage = self.snapshot_cluster("after_6385_outage")
            logs_6382 = self.get_filtered_logs(6382)

            failover_won = snap_outage["n6382_role"] == "master"
            waiting_votes = any("Waiting for votes" in ln for ln in logs_6382)

            return {
                "scenario": name,
                "slb_check": slb_check,
                "checkpoints": {
                    "real_ip_healthy": snap_before,
                    "after_switch_to_slb": snap_switched,
                    "after_6385_outage": snap_outage,
                },
                "logs_6382": logs_6382[-30:],
                "summary": {
                    "real_ip_all_connected": len(snap_before["same_host_disconnected"]) == 0,
                    "after_switch_same_host_pfail": len(snap_switched["same_host_pfail"]),
                    "after_switch_same_host_disconnected": len(snap_switched["same_host_disconnected"]),
                    "failover_succeeded": failover_won,
                    "n6382_waiting_for_votes": waiting_votes,
                    "outage_cluster_states": snap_outage["cluster_states"],
                },
            }
        finally:
            self.save_scenario_logs(name)
            self.cleanup_docker()

    def run_s3_separate_service_outage_and_recovery(self) -> dict[str, Any]:
        """Exact incident reproduction: manually stop/start 6385 while 6386 stays up, then restart 6386."""
        name = "S3_separate_service_outage_and_recovery"
        log(f"=== Running {name} (redis={self.redis_image}, slb_mode={self.slb_mode}) ===")
        sdir = self.setup_infra(name, self.slb_mode)
        try:
            slb_check = self.bootstrap_production_slb_cluster(sdir)
            time.sleep(self.t_pfail_wait)
            snap_init = self.snapshot_cluster("initial_slb")

            # Phase A: Stop ONLY master 6385 (6386 remains up on Host 3).
            log(f"Phase A: Stopping ONLY master 6385 (6386 stays up); waiting {self.t_fail_wait:.1f}s ...")
            self.stop_node(6385)
            time.sleep(self.t_fail_wait)
            snap_outage = self.snapshot_cluster("phase_a_6385_down")

            # Phase B: Start 6385 back up; wait past CLUSTER_FAIL_UNDO window (2*timeout + 10s).
            log(f"Phase B: Starting master 6385 back up; waiting {self.t_fail_undo_wait:.1f}s (past FAIL_UNDO) ...")
            self.start_existing_node(6385)
            self.wait_node_ready(6385)
            time.sleep(self.t_fail_undo_wait)
            snap_6385_back = self.snapshot_cluster("phase_b_6385_restarted")

            # Phase C: Manually restart slave 6386 (preserving nodes-6386.conf).
            log(f"Phase C: Restarting slave 6386 separately; waiting {self.t_fail_undo_wait:.1f}s ...")
            self.restart_node(6386)
            self.wait_node_ready(6386)
            time.sleep(self.t_fail_undo_wait)
            snap_6386_restarted = self.snapshot_cluster("phase_c_6386_restarted")

            logs_6382 = self.get_filtered_logs(6382)
            logs_6386 = self.get_filtered_logs(6386)

            v_b = snap_6385_back["n6386_view_of_6385"] or {}
            v_c = snap_6386_restarted["n6386_view_of_6385"] or {}

            return {
                "scenario": name,
                "slb_check": slb_check,
                "checkpoints": {
                    "initial_slb": snap_init,
                    "phase_a_6385_down": snap_outage,
                    "phase_b_6385_restarted": snap_6385_back,
                    "phase_c_6386_restarted": snap_6386_restarted,
                },
                "logs_6382": logs_6382[-30:],
                "logs_6386": logs_6386[-30:],
                "summary": {
                    "failover_succeeded": snap_outage["n6382_role"] == "master",
                    "n6382_waiting_for_votes": any("Waiting for votes" in ln for ln in logs_6382),
                    "phase_a_6386_marks_6385_fail": bool((snap_outage["n6386_view_of_6385"] or {}).get("has_fail")),
                    "phase_b_others_ok": all(
                        snap_6385_back["cluster_states"][str(p)] == "ok" for p in [6381, 6382, 6383, 6384, 6385]
                    ),
                    "phase_b_6386_cluster_state": snap_6385_back["n6386_cluster_state"],
                    "phase_b_6386_sees_6385_flags": v_b.get("flags", []),
                    "phase_b_6386_sees_6385_fail": bool(v_b.get("has_fail")),
                    "phase_c_6386_cluster_state": snap_6386_restarted["n6386_cluster_state"],
                    "phase_c_6386_sees_6385_flags": v_c.get("flags", []),
                    "phase_c_6386_sees_6385_fail": bool(v_c.get("has_fail")),
                },
            }
        finally:
            self.save_scenario_logs(name)
            self.cleanup_docker()

    def run_s4_both_stopped_staggered_start(self) -> dict[str, Any]:
        """Stop both 6385 & 6386 (> timeout), then compare starting 6386-first vs 6385-first."""
        name = "S4_both_stopped_staggered_start"
        log(f"=== Running {name} (redis={self.redis_image}, slb_mode={self.slb_mode}) ===")

        # Sub-case 4a: 6386 starts BEFORE 6385
        sdir_a = self.setup_infra(f"{name}_6386_first", self.slb_mode)
        try:
            self.bootstrap_production_slb_cluster(sdir_a)
            time.sleep(self.t_pfail_wait)
            log(f"Sub-case 4a: Stopping BOTH 6385 and 6386; waiting {self.t_fail_wait:.1f}s ...")
            self.stop_node(6385)
            self.stop_node(6386)
            time.sleep(self.t_fail_wait)
            snap_4a_down = self.snapshot_cluster("4a_both_down")

            log(f"Sub-case 4a: Starting 6386 FIRST; waiting {self.t_timeout + 3.0:.1f}s ...")
            self.start_existing_node(6386)
            self.wait_node_ready(6386)
            time.sleep(self.t_timeout + 3.0)
            snap_4a_6386_up = self.snapshot_cluster("4a_6386_up_before_6385")

            log(f"Sub-case 4a: Starting 6385 SECOND; waiting {self.t_fail_undo_wait:.1f}s ...")
            self.start_existing_node(6385)
            self.wait_node_ready(6385)
            time.sleep(self.t_fail_undo_wait)
            snap_4a_final = self.snapshot_cluster("4a_after_both_up")
        finally:
            self.save_scenario_logs(f"{name}_6386_first")
            self.cleanup_docker()

        # Sub-case 4b: 6385 starts BEFORE 6386
        sdir_b = self.setup_infra(f"{name}_6385_first", self.slb_mode)
        try:
            self.bootstrap_production_slb_cluster(sdir_b)
            time.sleep(self.t_pfail_wait)
            log(f"Sub-case 4b: Stopping BOTH 6385 and 6386; waiting {self.t_fail_wait:.1f}s ...")
            self.stop_node(6385)
            self.stop_node(6386)
            time.sleep(self.t_fail_wait)
            snap_4b_down = self.snapshot_cluster("4b_both_down")

            log(f"Sub-case 4b: Starting 6385 FIRST; waiting {self.t_fail_undo_wait:.1f}s ...")
            self.start_existing_node(6385)
            self.wait_node_ready(6385)
            time.sleep(self.t_fail_undo_wait)
            snap_4b_6385_up = self.snapshot_cluster("4b_6385_recovered_first")

            log(f"Sub-case 4b: Starting 6386 SECOND; waiting {self.t_pfail_wait:.1f}s ...")
            self.start_existing_node(6386)
            self.wait_node_ready(6386)
            time.sleep(self.t_pfail_wait)
            snap_4b_final = self.snapshot_cluster("4b_after_both_up")
        finally:
            self.save_scenario_logs(f"{name}_6385_first")
            self.cleanup_docker()

        va = snap_4a_final["n6386_view_of_6385"] or {}
        vb = snap_4b_final["n6386_view_of_6385"] or {}
        return {
            "scenario": name,
            "checkpoints": {
                "4a_both_down": snap_4a_down,
                "4a_6386_up_before_6385": snap_4a_6386_up,
                "4a_after_both_up": snap_4a_final,
                "4b_both_down": snap_4b_down,
                "4b_6385_recovered_first": snap_4b_6385_up,
                "4b_after_both_up": snap_4b_final,
            },
            "summary": {
                "sub4a_6386_first_cluster_state": snap_4a_final["n6386_cluster_state"],
                "sub4a_6386_first_sees_6385_flags": va.get("flags", []),
                "sub4a_6386_first_sees_6385_fail": bool(va.get("has_fail")),
                "sub4b_6385_first_cluster_state": snap_4b_final["n6386_cluster_state"],
                "sub4b_6385_first_sees_6385_flags": vb.get("flags", []),
                "sub4b_6385_first_sees_6385_fail": bool(vb.get("has_fail")),
            },
        }

    def run_s5_full_cluster_restart_after_incident(self) -> dict[str, Any]:
        """After failed failover (6386 persists 6385 as FAIL), restart entire cluster preserving nodes.conf."""
        name = "S5_full_cluster_restart_after_incident"
        log(f"=== Running {name} (redis={self.redis_image}, slb_mode={self.slb_mode}) ===")

        # Sub-case 5a: Simultaneous full cluster restart (independent clean incident).
        sdir_a = self.setup_infra(f"{name}_simultaneous", self.slb_mode)
        try:
            self.bootstrap_production_slb_cluster(sdir_a)
            time.sleep(self.t_pfail_wait)

            log(f"Sub-case 5a: Triggering incident (stopping 6385 for {self.t_fail_wait:.1f}s while 6386 is up) ...")
            self.stop_node(6385)
            time.sleep(self.t_fail_wait)
            snap_incident_a = self.snapshot_cluster("5a_incident_before_restart")

            log("Sub-case 5a: Simultaneous full cluster restart (preserving nodes.conf) ...")
            for port in ALL_PORTS:
                self.stop_node(port)
            for port in ALL_PORTS:
                self.start_existing_node(port)
            for port in ALL_PORTS:
                self.wait_node_ready(port)
            log(f"Waiting {self.t_fail_undo_wait:.1f}s after simultaneous restart ...")
            time.sleep(self.t_fail_undo_wait)
            snap_5a = self.snapshot_cluster("5a_after_simultaneous_restart")
        finally:
            self.save_scenario_logs(f"{name}_simultaneous")
            self.cleanup_docker()

        # Sub-case 5b: Rolling host-by-host restart (independent clean incident).
        sdir_b = self.setup_infra(f"{name}_rolling", self.slb_mode)
        try:
            self.bootstrap_production_slb_cluster(sdir_b)
            time.sleep(self.t_pfail_wait)

            log(f"Sub-case 5b: Triggering incident (stopping 6385 for {self.t_fail_wait:.1f}s while 6386 is up) ...")
            self.stop_node(6385)
            time.sleep(self.t_fail_wait)
            snap_incident_b = self.snapshot_cluster("5b_incident_before_restart")

            log("Sub-case 5b: Rolling restart Host 1 -> Host 2 -> Host 3 (preserving nodes.conf) ...")
            for pair in [(6381, 6382), (6383, 6384), (6385, 6386)]:
                for p in pair:
                    self.stop_node(p)
                for p in pair:
                    self.start_existing_node(p)
                for p in pair:
                    self.wait_node_ready(p)
                time.sleep(2.0)
            log(f"Waiting {self.t_fail_undo_wait:.1f}s after rolling restart ...")
            time.sleep(self.t_fail_undo_wait)
            snap_5b = self.snapshot_cluster("5b_after_rolling_restart")
        finally:
            self.save_scenario_logs(f"{name}_rolling")
            self.cleanup_docker()

        v5a = snap_5a["n6386_view_of_6385"] or {}
        v5b = snap_5b["n6386_view_of_6385"] or {}
        return {
            "scenario": name,
            "checkpoints": {
                "5a_incident_before_restart": snap_incident_a,
                "5a_after_simultaneous_restart": snap_5a,
                "5b_incident_before_restart": snap_incident_b,
                "5b_after_rolling_restart": snap_5b,
            },
            "summary": {
                "before_restart_nodes_6386_conf_6385": snap_incident_a["nodes_6386_conf_6385_line"],
                "5a_all_others_ok": all(
                    snap_5a["cluster_states"][str(p)] == "ok" for p in [6381, 6382, 6383, 6384, 6385]
                ),
                "5a_6386_cluster_state": snap_5a["n6386_cluster_state"],
                "5a_6386_sees_6385_flags": v5a.get("flags", []),
                "5a_6386_sees_6385_fail": bool(v5a.get("has_fail")),
                "5b_all_others_ok": all(
                    snap_5b["cluster_states"][str(p)] == "ok" for p in [6381, 6382, 6383, 6384, 6385]
                ),
                "5b_6386_cluster_state": snap_5b["n6386_cluster_state"],
                "5b_6386_sees_6385_flags": v5b.get("flags", []),
                "5b_6386_sees_6385_fail": bool(v5b.get("has_fail")),
            },
        }

    def run_s6_quick_separate_restart(self) -> dict[str, Any]:
        """Quick separate restart of 6385 then 6386 (< cluster-node-timeout, no FAIL triggered)."""
        name = "S6_quick_separate_restart"
        log(f"=== Running {name} (redis={self.redis_image}, slb_mode={self.slb_mode}) ===")
        sdir = self.setup_infra(name, self.slb_mode)
        try:
            self.bootstrap_production_slb_cluster(sdir)
            time.sleep(self.t_pfail_wait)

            log("Quickly restarting master 6385 (< node-timeout) ...")
            self.restart_node(6385)
            self.wait_node_ready(6385)
            time.sleep(2.0)

            log("Quickly restarting slave 6386 (< node-timeout) ...")
            self.restart_node(6386)
            self.wait_node_ready(6386)

            log(f"Waiting {self.t_pfail_wait:.1f}s after quick separate restarts ...")
            time.sleep(self.t_pfail_wait)
            snap = self.snapshot_cluster("after_quick_separate_restart")
            v = snap["n6386_view_of_6385"] or {}
            return {
                "scenario": name,
                "checkpoints": {"after_quick_separate_restart": snap},
                "summary": {
                    "all_nodes_cluster_ok": snap["all_ok"],
                    "n6386_cluster_state": snap["n6386_cluster_state"],
                    "n6386_sees_6385_flags": v.get("flags", []),
                    "n6386_sees_6385_fail": bool(v.get("has_fail")),
                    "n6386_sees_6385_pfail": bool(v.get("has_pfail")),
                },
            }
        finally:
            self.save_scenario_logs(name)
            self.cleanup_docker()

    def run_s7_control_failover(self) -> dict[str, Any]:
        """Control group (hairpin_ok or direct_ip): failover MUST succeed and all 6 nodes recover cleanly."""
        name = f"S7_control_{self.slb_mode}"
        log(f"=== Running {name} (redis={self.redis_image}, mode={self.slb_mode}) ===")
        slb_container_mode = "hairpin_ok"
        announce_mode = "direct_ip" if self.slb_mode == "direct_ip" else "slb"
        sdir = self.setup_infra(name, slb_container_mode)
        try:
            slb_check = self.bootstrap_cluster(sdir, announce_mode=announce_mode)
            time.sleep(self.t_pfail_wait)
            snap_init = self.snapshot_cluster("control_baseline")

            log(f"Control: Stopping master 6385 for {self.t_fail_wait:.1f}s ...")
            self.stop_node(6385)
            time.sleep(self.t_fail_wait)
            snap_outage = self.snapshot_cluster("control_during_outage")

            log(f"Control: Starting old master 6385 back up; waiting {self.t_pfail_wait:.1f}s ...")
            self.start_existing_node(6385)
            self.wait_node_ready(6385)
            time.sleep(self.t_pfail_wait)
            snap_recovered = self.snapshot_cluster("control_recovered")

            logs_6382 = self.get_filtered_logs(6382)
            failover_won = snap_outage["n6382_role"] == "master"
            recovered_clean = (
                snap_recovered["all_ok"]
                and snap_recovered["n6385_role"] == "slave"
                and len(snap_recovered["same_host_fail"]) == 0
                and len(snap_recovered["same_host_pfail"]) == 0
                and len(snap_recovered["same_host_disconnected"]) == 0
            )
            if not failover_won:
                raise AssertionError(
                    f"Control scenario {name} failed: expected 6382 to promote to master, "
                    f"got role={snap_outage['n6382_role']}"
                )
            if not recovered_clean:
                raise AssertionError(
                    f"Control scenario {name} failed: cluster did not recover cleanly: "
                    f"states={snap_recovered['cluster_states']} "
                    f"same_host_pfail={snap_recovered['same_host_pfail']}"
                )

            return {
                "scenario": name,
                "slb_check": slb_check,
                "checkpoints": {
                    "control_baseline": snap_init,
                    "control_during_outage": snap_outage,
                    "control_recovered": snap_recovered,
                },
                "logs_6382": logs_6382[-30:],
                "summary": {
                    "baseline_all_connected": len(snap_init["same_host_disconnected"]) == 0,
                    "failover_succeeded": failover_won,
                    "old_master_demoted_to_slave": snap_recovered["n6385_role"] == "slave",
                    "recovered_all_ok": snap_recovered["all_ok"],
                    "recovered_zero_pfail_fail": (
                        len(snap_recovered["same_host_fail"]) == 0
                        and len(snap_recovered["same_host_pfail"]) == 0
                    ),
                },
            }
        finally:
            self.save_scenario_logs(name)
            self.cleanup_docker()


def format_job_markdown(report: dict[str, Any]) -> str:
    lines = [
        f"## Redis `{report['redis_image']}` (actual `{report['redis_version_actual']}`) — SLB mode `{report['slb_mode']}`",
        "",
        f"- `cluster-node-timeout`: `{report['node_timeout_ms']} ms`",
        "",
        "| Scenario | Key Observations |",
        "|---|---|",
    ]
    for sc_name, sc_data in report["scenarios"].items():
        summary_str = ", ".join(f"`{k}={v}`" for k, v in sc_data.get("summary", {}).items())
        lines.append(f"| `{sc_name}` | {summary_str} |")
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description="Redis Cluster SLB hairpin reproduction runner")
    parser.add_argument("--redis-image", required=True, help="Docker image, e.g. redis:8.10-alpine")
    parser.add_argument(
        "--slb-mode",
        required=True,
        choices=["drop", "rst", "hairpin_ok", "direct_ip"],
        help="SLB hairpin simulation mode",
    )
    parser.add_argument(
        "--scenarios",
        default="S1,S2,S3,S4,S5,S6",
        help="Comma-separated list of scenarios (S1..S7)",
    )
    parser.add_argument("--node-timeout-ms", type=int, default=5000)
    parser.add_argument("--output-dir", type=Path, default=Path("results"))
    args = parser.parse_args()

    repo_root = Path(__file__).resolve().parent.parent
    harness = ReproHarness(
        redis_image=args.redis_image,
        slb_mode=args.slb_mode,
        node_timeout_ms=args.node_timeout_ms,
        output_dir=args.output_dir,
        repo_root=repo_root,
    )
    harness.ensure_images()

    dispatch = {
        "S1": harness.run_s1_direct_slb_baseline,
        "S2": harness.run_s2_real_ip_then_switch_slb,
        "S3": harness.run_s3_separate_service_outage_and_recovery,
        "S4": harness.run_s4_both_stopped_staggered_start,
        "S5": harness.run_s5_full_cluster_restart_after_incident,
        "S6": harness.run_s6_quick_separate_restart,
        "S7": harness.run_s7_control_failover,
    }

    requested = [s.strip().upper() for s in args.scenarios.split(",") if s.strip()]
    results: dict[str, Any] = {}
    for code in requested:
        if code not in dispatch:
            raise ValueError(f"Unknown scenario code: {code}")
        results[code] = dispatch[code]()

    report = {
        "redis_image": args.redis_image,
        "redis_version_actual": harness.redis_version_actual,
        "slb_mode": args.slb_mode,
        "node_timeout_ms": args.node_timeout_ms,
        "scenarios": results,
    }

    args.output_dir.mkdir(parents=True, exist_ok=True)
    result_json = args.output_dir / "result.json"
    result_json.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")

    md = format_job_markdown(report)
    (args.output_dir / "summary.md").write_text(md, encoding="utf-8")

    gh_summary = os.environ.get("GITHUB_STEP_SUMMARY")
    if gh_summary:
        with open(gh_summary, "a", encoding="utf-8") as f:
            f.write(md + "\n")

    log(f"Completed successfully. Report written to {result_json}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
