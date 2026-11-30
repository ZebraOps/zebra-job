# 配置参考（本仓库）

来源：环境变量（前缀 `ZEBRA_JOB_`）。改完需重启。

| 变量 | 默认 | 说明 |
|---|---|---|
| `ZEBRA_JOB_DSN` | 本机 zebra_job | 主库 |
| `ZEBRA_JOB_TICK` | 5 | 调度扫描间隔（秒） |
| `ZEBRA_JOB_LEADER_TTL` | 15 | 选主租约（秒） |
| `ZEBRA_JOB_INSTANCE` | 主机名-pid | 实例标识，多副本必须唯一 |
| `ZEBRA_JOB_MISFIRE_GRACE` | 120 | 迟多少秒算 misfire |
| `ZEBRA_JOB_WORKERS` | 8 | 线程池大小 |
| `ZEBRA_JOB_ALERT_URL` / `_TOKEN` | 4127 | 失败信号送 ZebraAlert |
| `ZEBRA_JOB_AUTOINIT` | 0 | 启动时自动建表 |
