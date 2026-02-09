# ALB 日志分析平台 — 架构设计

## 1. 系统概述

本方案将 AWS ALB（Application Load Balancer）的访问日志，通过 **Lambda + Athena** 进行 ETL 转换为 Parquet 列式存储，最终通过 **QuickSight** 提供可视化分析能力。

**核心目标：**
- 原始日志自动按 5 分钟粒度分区，增量 ETL 延迟 ~10 分钟
- Parquet 列式存储，大幅降低 Athena 扫描量和查询成本
- QuickSight Direct Query 模式，手动刷新即可看到最新数据

## 2. 架构图

```
┌──────────────────────────────────────────────────────────────────────┐
│                         数据流全景                                    │
├──────────────────────────────────────────────────────────────────────┤
│                                                                      │
│  ① ALB 产生访问日志（每 5 分钟写入一次）                               │
│     │                                                                │
│     ▼                                                                │
│  S3: AWSLogs/{AccountId}/elasticloadbalancing/{Region}/YYYY/MM/DD/   │
│     │  (.log.gz 格式，按天目录，无小时分区)                             │
│     │                                                                │
│     ▼  S3 PutObject Event                                            │
│     │                                                                │
│  ② Lambda: partition-router （轻量级，秒级触发）                      │
│     │  解析文件名时间戳 → 复制到 5 分钟粒度分区目录                     │
│     │                                                                │
│     ▼                                                                │
│  S3: hourly-raw/year=YYYY/month=MM/day=DD/hour=HH/minute=MM/        │
│     │  （按 5 分钟分区的原始日志副本）                                  │
│     │                                                                │
│     ▼                                                                │
│  Athena 源表: alb_logs_raw （RegexSerDe 解析, Glue Catalog 分区）    │
│     │                                                                │
│     │  ③ EventBridge (每 5 分钟) → Lambda: hourly-etl                │
│     │     a. ALTER TABLE ADD PARTITION (注册源表新分区)                │
│     │     b. 清理目标分区旧文件                                       │
│     │     c. INSERT INTO ... SELECT ... WHERE minute=上一窗口         │
│     │                                                                │
│     ▼                                                                │
│  S3: parquet/year=YYYY/month=MM/day=DD/hour=HH/minute=MM/*.parquet   │
│     │  （Parquet + Snappy 压缩，列式存储）                             │
│     │                                                                │
│     ▼                                                                │
│  Athena 目标表: alb_logs_parquet （Glue Catalog 分区）               │
│     │                                                                │
│     ▼                                                                │
│  ④ QuickSight Dashboard （Direct Query, 手动刷新）                   │
│     - 请求量趋势                                                     │
│     - HTTP 状态码分布                                                │
│     - Top 请求路径                                                   │
│     - 客户端 IP 分布                                                 │
│     - 平均响应时间趋势                                                │
│                                                                      │
└──────────────────────────────────────────────────────────────────────┘
```

## 3. 核心设计决策

### 3.1 为什么用 Lambda 做 5 分钟分区路由，而不是直接让 Athena 扫描原始路径？

ALB 原始日志目录结构只到**天级别** (`YYYY/MM/DD/`)，没有小时目录。如果 Athena 直接扫描，增量 ETL 最细只能按天操作，一天 100GB 的场景下每次扫描成本 $0.5。

通过 Lambda 将文件路由到 `hour=HH/minute=MM` 子目录后，Athena 增量 ETL 每次只扫描 **5 分钟** 的数据（约 0.35GB），成本极低。与 ALB 的 5 分钟写入周期天然对齐，数据延迟缩短到 ~10 分钟。

| 方案 | 每次扫描量 (100GB/天) | 每次成本 |
|------|----------------------|---------|
| 按天分区 | ~100GB | $0.50 |
| 按 5 分钟分区 | ~0.35GB | < $0.01 |

### 3.2 为什么用 Athena INSERT INTO 转 Parquet，而不是 Lambda 直接用 PyArrow？

| 对比项 | Athena INSERT INTO | Lambda + PyArrow |
|--------|-------------------|-----------------|
| 月成本 (100GB/天) | ~$15 | ~$15 |
| 复杂度 | SQL，简单 | 需要 PyArrow Layer |
| Parquet 质量 | Athena 原生优化 | 需手动调优 |
| 与现有表兼容 | Schema 完全一致 | 需保证一致 |

两者成本相当，选择 Athena 是因为 SQL 更简单且 Schema 天然一致。

### 3.3 为什么不用 Partition Projection？

Partition Projection 适合查询总是带分区过滤条件的场景。但 QuickSight 的初始化查询不带 WHERE 条件，导致 Athena 要检查 `7年×12月×31天×24小时×12窗口 = 749,952` 个 S3 路径，直接超时。

改用 **Glue Catalog 实际分区**后，只注册有数据的分区（如 3 个），无条件查询也能秒级返回。

> **经验教训：** 当下游消费者（如 QuickSight）可能不带分区条件查询时，应使用 Glue Catalog 分区而非 Partition Projection。

### 3.4 增量 ETL 如何避免数据重复？

ETL Lambda 在执行 INSERT INTO 前，先**删除目标分区的所有 Parquet 文件**，再写入。等价于对该 5 分钟分区做 "覆盖写入"：

```
1. S3 delete: parquet/year=2026/month=02/day=09/hour=03/minute=20/*
2. Athena INSERT INTO ... WHERE hour='03' AND minute='20'
```

这样即使 Lambda 重复触发（EventBridge 至少一次语义），结果也是幂等的。

## 4. S3 目录结构

```
s3://<BUCKET>/
├── AWSLogs/<AccountId>/elasticloadbalancing/<Region>/  ← ALB 原始日志
│   └── YYYY/MM/DD/*.log.gz
├── hourly-raw/                                         ← Lambda 路由后的 5 分钟分区
│   └── year=YYYY/month=MM/day=DD/hour=HH/minute=MM/*.log.gz
├── parquet/                                            ← Athena 转换的 Parquet
│   └── year=YYYY/month=MM/day=DD/hour=HH/minute=MM/*.parquet
└── athena-results/                                     ← Athena 查询结果
```

## 5. 资源清单

| 资源类型 | 名称 | 用途 |
|---------|------|------|
| S3 Bucket | `<BUCKET>` | 存储所有数据 |
| Lambda | `alb-log-partition-router` | S3 Event 触发，按 5 分钟粒度分区路由 |
| Lambda | `alb-log-hourly-etl` | 每 5 分钟增量 Athena ETL |
| IAM Role | `alb-log-partition-router-role` | 分区路由 Lambda 的执行角色 |
| IAM Role | `alb-log-hourly-etl-role` | 增量 ETL Lambda 的执行角色 |
| EventBridge Rule | `alb-log-hourly-etl-schedule` | 每 5 分钟触发增量 ETL |
| Athena Database | `alb_logs` | 存放表定义 |
| Athena Table | `alb_logs.alb_logs_raw` | 原始日志源表 (RegexSerDe) |
| Athena Table | `alb_logs.alb_logs_parquet` | Parquet 目标表 |
| QuickSight DataSource | `alb-logs-athena` | Athena 连接 |
| QuickSight DataSet | `alb-logs-parquet` | Direct Query 数据集 |
| QuickSight Dashboard | `alb-logs-dashboard` | 可视化仪表板 |

## 6. 成本估算 (100GB/天原始日志)

| 项目 | 月成本 |
|------|--------|
| Lambda (partition-router) | < $1 |
| Lambda (hourly-etl, 每 5 分钟) | < $2 |
| Athena ETL 扫描 (每 5 分钟扫 ~0.35GB) | ~$15 |
| S3 存储 (Parquet ~15GB/天) | ~$10 |
| S3 请求 (CopyObject, GET/PUT) | < $5 |
| QuickSight (Direct Query) | 按用户计费 |
| **合计 (不含 QuickSight)** | **~$32/月** |
