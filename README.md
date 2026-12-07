# Redis Cluster SLB 无环回故障复现与跨版本验证

本仓库通过 Docker 模拟 3 主 3 从 Redis Cluster 部署在不支持环回（Hairpin，同主机经虚拟 IP 访问自身后端）的四层负载均衡器（SLB）之后的网络环境，并借助 GitHub Actions 在多个 Redis 7.x 与 8.x 版本上对比故障转移与重启恢复行为。

## 问题背景

3 台服务器部署 3 主 3 从 Redis Cluster，每台服务器同时运行 1 个主节点与 1 个从节点，主从关系跨主机分布。所有节点均将 `cluster-announce-ip` 配置为 SLB 的虚拟 IP 地址，且 SLB 不支持同主机环回访问。

在该拓扑下会出现两类典型问题：

1. **单机故障演练时故障转移失败**：停止 3 号主机的主节点 `6385` 并等待超过 `cluster-node-timeout` 后，其位于 1 号主机的从节点 `6382` 发起选举，在 3 主集群中需要获得至少 2 张主节点选票。此时存活的主节点为 `6381`（1 号主机）和 `6383`（2 号主机）。由于 `6382` 与 `6381` 位于同一主机，经 SLB 无法建立集群总线连接，`6382` 只能获得 `6383` 的 1 张选票，选举持续等待并超时失败，集群进入 `cluster_state:fail`。
2. **重启节点或重启集群后状态仍未完全恢复**：故障期间若 `6386`（与 `6385` 同在 3 号主机）收到其他节点广播的 `6385` `FAIL` 状态并写入 `nodes-6386.conf`，即使后续重新启动 `6385` 或保留 `nodes-*.conf` 重启整个集群，其他 5 个节点均可通过 SLB 与 `6385` 直接通信并在超过 `FAIL` 撤销时间窗口后恢复 `ok`，而 `6386` 始终无法与同机 `6385` 直接通信，因此可能持续将 `6385` 视为 `fail` 不可用状态。

## 模拟拓扑与网络设计

所有测试均使用纯测试网段 `172.28.0.0/24` 与测试口令，不包含任何真实环境信息。

| 模拟角色 | 容器网络命名空间 | IP 地址 | Redis 节点与角色 | 槽位 / 复制目标 |
|---|---|---|---|---|
| Host 1 | `host1` | `172.28.0.11` | `6381`（主）、`6382`（从） | `6381`: `0-5460`；`6382` 复制 `6385` |
| Host 2 | `host2` | `172.28.0.12` | `6383`（主）、`6384`（从） | `6383`: `5461-10922`；`6384` 复制 `6381` |
| Host 3 | `host3` | `172.28.0.13` | `6385`（主）、`6386`（从） | `6385`: `10923-16383`；`6386` 复制 `6383` |
| SLB | `slb` | `172.28.0.100` | 转发 `6381..6386` 与 `16381..16386` | `iptables` 全 NAT 转发并控制同机环回策略 |
| Controller | `redis-ctl` | `172.28.0.200` | 外部管理客户端 | 执行集群初始化与各节点状态采集 |

每台主机的两个 Redis 容器通过 `--network container:hostN` 共享同一个网络命名空间与 IP 地址。`slb` 容器支持 3 种转发策略，并额外提供直连真实 IP 的对照组：

- `drop`：跨主机流量通过 `DNAT + MASQUERADE` 正常转发，同主机访问 SLB 对应端口时直接丢弃数据包（模拟四层 SLB 无环回导致的连接超时）。
- `rst`：跨主机流量正常转发，同主机访问 SLB 对应端口时立即返回 TCP RST（模拟连接立即被拒绝）。
- `hairpin_ok`（对照组）：允许同主机流量经 SLB 转发并通过 `MASQUERADE` 完成地址转换，验证环回正常时的故障转移行为。
- `direct_ip`（对照组）：各节点将 `cluster-announce-ip` 设置为各自真实主机 IP（`172.28.0.11/12/13`），验证不使用 SLB 广播地址时的故障转移行为。

## 测试场景说明

测试脚本 [repro_runner.py](scripts/repro_runner.py) 按场景编号执行，每个场景使用独立目录并自动保存全部节点日志与 `nodes-*.conf` 文件：

- `S1_direct_slb_baseline`：直接使用 SLB 地址作为 `cluster-announce-ip` 从零组建集群，观察同机从节点因无法接收同机主节点的直接 `PING`/`PONG` 槽位位图而停留在不完整槽位与 `cluster_state:fail` 的现象，同时记录同机 `fail?`（`PFAIL`）。
- `S2_real_ip_then_switch_slb`：先不配置 `cluster-announce-ip` 以真实主机 IP 组建健康集群，再改为配置 SLB 虚拟 IP 并重启全部节点（保留 `nodes-*.conf`），验证集群总线迁移至 SLB 后同机连接是否中断及故障转移是否仍然失败。后续 `S3–S6` 均采用此方式初始化，以还原“全节点 `cluster_state:ok` 且持有完整 16384 槽位但同机总线不通”的线上运行态。
- `S3_separate_service_outage_and_recovery`：还原手动分别重启单机主从服务的过程。先仅停止主节点 `6385`（保持 `6386` 运行）超过 `cluster-node-timeout`，观察 `6382` 选票不足与 `6386` 将 `6385` 标记为 `fail`；随后启动 `6385` 并等待超过 `FAIL` 撤销时间窗口（`2 * cluster-node-timeout + 10s`），检查其余 5 节点与 `6386` 的状态差异；最后再单独重启 `6386`（保留 `nodes-6386.conf`）并再次观察。
- `S4_both_stopped_staggered_start`：同时停止 `6385` 与 `6386` 超过 `cluster-node-timeout`，分别验证两种恢复顺序：`S4a` 先启动 `6386` 再启动 `6385`，以及 `S4b` 先启动 `6385` 并等待 `FAIL` 撤销后再启动 `6386`。
- `S5_full_cluster_restart_after_incident`：在 `6385` 故障且 `6386` 已持久化 `fail` 标志后，保留 `nodes-*.conf` 分别执行全集群同时重启（`S5a`）与按主机顺序滚动重启（`S5b`），检查 `6386` 是否仍然认为 `6385` 不可用。
- `S6_quick_separate_restart`：在短于 `cluster-node-timeout` 的停机时间内先后快速重启 `6385` 与 `6386`，验证未触发 `FAIL` 时各节点是否保持 `cluster_state:ok`。
- `S7_control_failover`：在 `hairpin_ok` 与 `direct_ip` 对照组中执行 `6385` 长时间停机与恢复，断言 `6382` 成功升为主节点且 `6385` 恢复后自动降级为从节点，全部节点无 `fail` 或 `fail?`。

## GitHub Actions 跨版本验证矩阵

工作流文件 [.github/workflows/redis-cluster-repro.yml](.github/workflows/redis-cluster-repro.yml) 在推送到 `main` 分支或手动触发 `workflow_dispatch` 时运行：

- **SLB 无环回矩阵**：覆盖 `redis:7.0-alpine`、`7.2-alpine`、`7.4-alpine`、`8.0-alpine`、`8.2-alpine`、`8.6-alpine`、`8.10-alpine`、`8.12-alpine`，每个版本分别运行 `drop` 与 `rst` 两种 SLB 模式下的 `S1–S6`。
- **对照组矩阵**：覆盖 `7.0-alpine`、`7.4-alpine`、`8.2-alpine`、`8.10-alpine`、`8.12-alpine`，每个版本运行 `hairpin_ok` 与 `direct_ip` 下的 `S7`。
- **自动汇总任务**：下载全部矩阵产出的 `result.json`，通过 [summarize_results.py](scripts/summarize_results.py) 生成跨版本对比表并自动检查 7.x 与 8.x 是否存在行为差异，直接输出到 GitHub Actions 的 Job Summary，同时将全部日志与 `nodes-*.conf` 作为 Artifact 保留。

## 关键验证结论

在 GitHub Actions 矩阵中实测覆盖 Redis `7.0.15`、`7.2.17`、`7.4.12`、`8.0.6`、`8.2.12`、`8.6.9`、`8.10.4`、`8.12.1`（含 `drop` 与 `rst` 两种 SLB 环回失败模式，以及 `hairpin_ok` 与 `direct_ip` 对照组），核心结论如下：

1. **Redis 7.x 与 8.x 在该问题上的协议行为完全一致**：不存在“Redis 7.x 可在同机无环回条件下完成故障转移或清除同机 `FAIL` 标志”的版本差异。所有版本在 `S1–S6` 上呈现一致机制，且对照组 `S7`（支持环回或使用真实主机 IP）在所有版本上均正常完成故障转移与恢复。
2. **直接用无环回 SLB 地址建群无法让从节点收敛（`S1`）**：Redis Cluster 中主节点的槽位位图（`myslots`）仅随该主节点直接发送的 `PING`/`PONG` 报文头传播，不会通过其他节点的 Gossip 段转告。因此从零直接以 SLB 地址建群时，3 个主节点可达 `16384` 槽位（`ok`），3 个从节点因无法与同机主节点通信，永远缺失同机主节点的槽位，停留在 `10922/10923` 槽位与 `cluster_state:fail`。只有先使用真实主机 IP 完成建群并把全部 16384 槽位写入 `nodes-*.conf`，再改为宣告 SLB 地址重启（`S2`），集群才会在重启后表面进入 `cluster_state:ok`。
3. **单机主节点停机超过 `cluster-node-timeout` 时故障转移必然失败（`S2`/`S3`）**：`6385` 下线后，`6382`（1 号主机）需获得至少 2 张主节点选票，但同机的 `6381` 经 SLB 无法建立集群总线连接，`6382` 仅能获得 `6383` 的 1 张选票，持续停留在 `Waiting for votes, but majority still not reached` 直至超时，集群变为 `cluster_state:fail`。
4. **重启节点或保留 `nodes-*.conf` 重启全集群后，`6386` 持续认为 `6385` 不可用（`S3`/`S4a`/`S5`）**：当 `6385` 被客观标记为 `FAIL` 且 `6386` 收到该状态（无论是在线收到还是持久化到 `nodes-6386.conf` 后重启加载），后续 `6385` 恢复上线时，跨主机的其余 5 个节点可通过 SLB 直接收到 `6385` 的 `PONG` 并在超过 `2 * cluster-node-timeout + 10s` 后清除 `FAIL` 标志恢复 `ok`；而 `6386` 无法与同机 `6385` 直接通信，永远收不到来自 `6385` 的直接 `PONG`，因此无论单独重启 `6386`、同时重启全集群（`S5a`）还是滚动重启全集群（`S5b`），`6386` 都会持续将 `6385` 保持为 `master,fail` 且自身处于 `cluster_state:fail`。
5. **为何单机重启在某些情况下看起来能够恢复（`S4b`/`S6` 与切换残留）**：实验验证了三种可表现为“恢复正常”的边界条件，可解释历史上“重启单服务器后集群恢复”的记忆：
   - **短于 `cluster-node-timeout` 的快速重启（`S6`）**：未触发客观 `FAIL`，各节点始终保持 `cluster_state:ok`（同机仅存在不影响可用性的 `PFAIL`）。
   - **同机两个服务同时停机后先启动主节点 `6385`（`S4b`）**：若 `6386` 在 `6385` 被标 `FAIL` 前已停止，且恢复时先启动 `6385` 并等待其他节点撤销其 `FAIL` 标志后再启动 `6386`，则 `6386` 从未接触过 `6385` 的 `FAIL` 状态，启动后保持 `cluster_state:ok`。
   - **从真实 IP 切换至 SLB 宣告地址时残留旧真实 IP**：若切换配置重启时存在时序竞态，使某个从节点的 `nodes-*.conf` 中仍保留着同机主节点的旧真实主机 IP，该从节点会继续通过本机真实 IP 直连同机主节点（绕过 SLB），从而可以收到直接 `PONG` 并清除 `FAIL`。
6. **修复建议**：将 `cluster-announce-ip` 改为各节点真实内网主机 IP（对照组 `direct_ip`），或在四层 SLB 上启用支持同主机环回的全 NAT 转发（对照组 `hairpin_ok`）。对于已处于 `6386` 持续认为 `6385` 为 `fail` 的存量状态，需在修复总线连通性后恢复直连通信，或清理受影响节点的异常 `nodes-*.conf` 状态重新收敛。

## 本地运行（Linux + Docker）

在安装有 Docker 与 Python 3.10+ 的 Linux 环境中可直接运行单个组合：

```bash
python3 scripts/repro_runner.py \
  --redis-image redis:8.10-alpine \
  --slb-mode drop \
  --scenarios S1,S2,S3,S4,S5,S6 \
  --node-timeout-ms 5000 \
  --output-dir results/local-8.10-drop
```

汇总多个本地输出目录的结果：

```bash
python3 scripts/summarize_results.py --input-dir results --output-md results/summary-all.md
```
