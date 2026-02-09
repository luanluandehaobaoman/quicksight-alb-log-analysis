# ALB 日志分析平台 — 部署手册

> 前置条件：已有 ALB 开启访问日志写入 S3，且 QuickSight Enterprise 已激活。
>
> 架构设计详见 [architecture.md](./architecture.md)

## 目录

1. [变量定义](#1-变量定义)
2. [S3 目录准备](#2-s3-目录准备)
3. [Athena 工作组配置](#3-athena-工作组配置)
4. [Lambda 1: 分区路由](#4-lambda-1-分区路由)
5. [历史数据回填](#5-历史数据回填)
6. [Athena 建表](#6-athena-建表)
7. [全量 CTAS 转 Parquet](#7-全量-ctas-转-parquet)
8. [Lambda 2: 增量 ETL](#8-lambda-2-增量-etl)
9. [QuickSight 配置](#9-quicksight-配置)
10. [验证与测试](#10-验证与测试)


---

## 1. 变量定义

以下变量在整个文档中反复使用，请替换为你自己的值。

> **重要：** 本文档的 AWS CLI 命令均依赖默认 region 配置。请确保 `aws configure get region` 返回值与 `REGION` 一致，或在每条命令中显式添加 `--region ${REGION}`。

```bash
export ACCOUNT_ID="${ACCOUNT_ID}"
export REGION="us-east-1"
export BUCKET="quicksight-demo-alb-logs-${ACCOUNT_ID}"
export ALB_LOG_PREFIX="AWSLogs/${ACCOUNT_ID}/elasticloadbalancing/${REGION}/"
export ATHENA_DB="alb_logs"
export ATHENA_WORKGROUP="primary"
```

---

## 2. S3 目录准备

```bash
aws s3api put-object --bucket ${BUCKET} --key hourly-raw/
aws s3api put-object --bucket ${BUCKET} --key parquet/
aws s3api put-object --bucket ${BUCKET} --key athena-results/
```

> 注意：`parquet/` 前缀的占位对象需要在 CTAS 之前删除，否则 CTAS 会报
> `HIVE_PATH_ALREADY_EXISTS` 错误。

---

## 3. Athena 工作组配置

```bash
aws athena update-work-group \
  --work-group ${ATHENA_WORKGROUP} \
  --configuration-updates "{
    \"ResultConfigurationUpdates\": {
      \"OutputLocation\": \"s3://${BUCKET}/athena-results/\"
    }
  }"
```

---

## 4. Lambda 1: 分区路由

### 4.1 功能说明

当 ALB 新日志文件到达 S3 时，自动解析文件名中的时间戳，复制到 5 分钟粒度分区目录。

```
输入: AWSLogs/.../20260209T0320Z_xxx.log.gz
输出: hourly-raw/year=2026/month=02/day=09/hour=03/minute=20/同名文件.log.gz
```

### 4.2 Lambda 代码

创建文件 `lambda/partition-router/lambda_function.py`：

```python
"""
ALB 日志分区路由 Lambda
功能：从 S3 Event 获取新的 ALB 日志文件，解析文件名中的时间戳，
     复制到 5 分钟粒度分区目录
     hourly-raw/year=YYYY/month=MM/day=DD/hour=HH/minute=MM/
"""
import re
import urllib.parse
import boto3

s3 = boto3.client('s3')

# ALB 日志文件名中的时间戳模式: 20260209T0320Z（捕获到分钟）
TIMESTAMP_PATTERN = re.compile(r'_(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})Z_')

LOG_SUFFIX = '.log.gz'


def lambda_handler(event, context):
    for record in event.get('Records', []):
        bucket = record['s3']['bucket']['name']
        key = urllib.parse.unquote_plus(record['s3']['object']['key'])

        if not key.endswith(LOG_SUFFIX):
            continue

        match = TIMESTAMP_PATTERN.search(key)
        if not match:
            print(f"跳过：无法从文件名解析时间戳: {key}")
            continue

        year, month, day, hour, raw_min = match.groups()
        minute = str(int(raw_min) // 5 * 5).zfill(2)
        filename = key.split('/')[-1]

        dest_key = (
            f"hourly-raw/year={year}/month={month}"
            f"/day={day}/hour={hour}/minute={minute}/{filename}"
        )

        s3.copy_object(
            Bucket=bucket,
            CopySource={'Bucket': bucket, 'Key': key},
            Key=dest_key,
        )
        print(f"已复制: {key} → {dest_key}")

    return {'statusCode': 200}
```

### 4.3 IAM Role

Trust policy（`lambda-trust-policy.json`）：

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {"Service": "lambda.amazonaws.com"},
      "Action": "sts:AssumeRole"
    }
  ]
}
```

权限策略（`partition-router-policy.json`）：

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": "arn:aws:s3:::${BUCKET}/AWSLogs/*"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject"],
      "Resource": "arn:aws:s3:::${BUCKET}/hourly-raw/*"
    },
    {
      "Effect": "Allow",
      "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      "Resource": "arn:aws:logs:${REGION}:${ACCOUNT_ID}:*"
    }
  ]
}
```

### 4.4 部署命令

```bash
# 创建 IAM Role
aws iam create-role \
  --role-name alb-log-partition-router-role \
  --assume-role-policy-document file://lambda-trust-policy.json

aws iam put-role-policy \
  --role-name alb-log-partition-router-role \
  --policy-name s3-access \
  --policy-document file://partition-router-policy.json

# 打包并创建 Lambda
cd lambda/partition-router
zip -j /tmp/partition-router.zip lambda_function.py

sleep 10  # 等待 IAM Role 传播

aws lambda create-function \
  --function-name alb-log-partition-router \
  --runtime python3.12 \
  --handler lambda_function.lambda_handler \
  --role "arn:aws:iam::${ACCOUNT_ID}:role/alb-log-partition-router-role" \
  --zip-file fileb:///tmp/partition-router.zip \
  --timeout 60 \
  --memory-size 128
```

### 4.5 配置 S3 Event Notification

```bash
# 授权 S3 调用 Lambda
aws lambda add-permission \
  --function-name alb-log-partition-router \
  --statement-id s3-invoke \
  --action lambda:InvokeFunction \
  --principal s3.amazonaws.com \
  --source-arn "arn:aws:s3:::${BUCKET}" \
  --source-account ${ACCOUNT_ID}

# 配置 S3 事件通知
cat > /tmp/s3-notification.json << EOF
{
  "LambdaFunctionConfigurations": [
    {
      "Id": "alb-log-to-hourly-partition",
      "LambdaFunctionArn": "arn:aws:lambda:${REGION}:${ACCOUNT_ID}:function:alb-log-partition-router",
      "Events": ["s3:ObjectCreated:*"],
      "Filter": {
        "Key": {
          "FilterRules": [
            {"Name": "prefix", "Value": "AWSLogs/"},
            {"Name": "suffix", "Value": ".log.gz"}
          ]
        }
      }
    }
  ]
}
EOF

aws s3api put-bucket-notification-configuration \
  --bucket ${BUCKET} \
  --notification-configuration file:///tmp/s3-notification.json
```

---

## 5. 历史数据回填

将已有的 ALB 日志文件复制到 5 分钟粒度分区目录：

```bash
#!/bin/bash
# backfill.sh - 回填历史日志到 5 分钟粒度分区
# 请先执行 Section 1 中的变量定义（export BUCKET=... 等）
SRC_PREFIX="${ALB_LOG_PREFIX}"

# 递归列出所有日期目录下的文件
aws s3 ls "s3://${BUCKET}/${SRC_PREFIX}" --recursive \
  | awk '{print $4}' \
  | grep '\.log\.gz$' \
  | while read key; do
    file=$(basename "$key")
    ts=$(echo "$file" | grep -oP '\d{8}T\d{4}')
    if [ -z "$ts" ]; then continue; fi
    year=${ts:0:4}; month=${ts:4:2}; day=${ts:6:2}; hour=${ts:9:2}
    raw_min=${ts:11:2}
    minute=$(printf '%02d' $(( (10#$raw_min / 5) * 5 )))
    dest="hourly-raw/year=${year}/month=${month}/day=${day}/hour=${hour}/minute=${minute}/${file}"
    aws s3 cp "s3://${BUCKET}/${key}" "s3://${BUCKET}/${dest}" --quiet
    echo "[OK] → ${dest}"
  done
```

---

## 6. Athena 建表

### 6.1 创建数据库

```sql
CREATE DATABASE IF NOT EXISTS alb_logs;
```

### 6.2 创建源表 (alb_logs_raw)

> **重要：** 此 SQL 中的 RegexSerDe 转义复杂，**必须通过 boto3 执行**，
> 不能用 aws cli（shell 会破坏转义）。详见 [踩坑记录 #1](#111-regexserde-转义问题)。

```python
"""create_raw_table.py — 用 boto3 创建 Athena 源表"""
import boto3, time

session = boto3.Session(profile_name='default')
client = session.client('athena', region_name='us-east-1')

# 替换为你的桶名
BUCKET = 'your-bucket-name'  # 替换为 Section 1 中 ${BUCKET} 的实际值

sql = rf"""
CREATE EXTERNAL TABLE alb_logs.alb_logs_raw (
  type string,
  time string,
  elb string,
  client_ip string,
  client_port int,
  target_ip string,
  target_port int,
  request_processing_time double,
  target_processing_time double,
  response_processing_time double,
  elb_status_code int,
  target_status_code string,
  received_bytes bigint,
  sent_bytes bigint,
  request_verb string,
  request_url string,
  request_proto string,
  user_agent string,
  ssl_cipher string,
  ssl_protocol string,
  target_group_arn string,
  trace_id string,
  domain_name string,
  chosen_cert_arn string,
  matched_rule_priority string,
  request_creation_time string,
  actions_executed string,
  redirect_url string,
  lambda_error_reason string,
  target_port_list string,
  target_status_code_list string,
  classification string,
  classification_reason string,
  conn_trace_id string
)
PARTITIONED BY (`year` string, `month` string, `day` string, `hour` string, `minute` string)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES (
  'serialization.format' = '1',
  'input.regex' = '([^ ]*) ([^ ]*) ([^ ]*) ([^ ]*):([0-9]*) ([^ ]*)[:-]([0-9]*) ([-.0-9]*) ([-.0-9]*) ([-.0-9]*) (|[-0-9]*) (-|[-0-9]*) ([-0-9]*) ([-0-9]*) \\\"([^ ]*) (.*) (- |[^ ]*)\\\" \\\"([^\\\"]*)\\\" ([A-Z0-9-_]+) ([A-Za-z0-9.-]*) ([^ ]*) \\\"([^\\\"]*)\\\" \\\"([^\\\"]*)\\\" \\\"([^\\\"]*)\\\" ([-.0-9]*) ([^ ]*) \\\"([^\\\"]*)\\\" \\\"([^\\\"]*)\\\" \\\"([^ ]*)\\\" \\\"([^\\\\s]+?)\\\" \\\"([^\\\\s]+)\\\" \\\"([^ ]*)\\\" \\\"([^ ]*)\\\" ?([^ ]*)?'
)
STORED AS INPUTFORMAT 'org.apache.hadoop.mapred.TextInputFormat'
OUTPUTFORMAT 'org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat'
LOCATION 's3://{BUCKET}/hourly-raw/'
"""

resp = client.start_query_execution(QueryString=sql, WorkGroup='primary')
qid = resp['QueryExecutionId']

while True:
    time.sleep(2)
    s = client.get_query_execution(QueryExecutionId=qid)
    state = s['QueryExecution']['Status']['State']
    if state in ('SUCCEEDED', 'FAILED', 'CANCELLED'):
        print(f"{state}: {s['QueryExecution']['Status'].get('StateChangeReason','')}")
        break
```

### 6.3 注册源表已有分区

```sql
MSCK REPAIR TABLE alb_logs.alb_logs_raw;
```

### 6.4 验证源表

```sql
SELECT type, time, client_ip, elb_status_code, request_url
FROM alb_logs.alb_logs_raw
WHERE year='2026' AND month='02' AND day='09' AND hour='03' AND minute='20'
LIMIT 5;
```

---

## 7. 全量 CTAS 转 Parquet

### 7.1 删除 parquet/ 占位对象

```bash
aws s3 rm "s3://${BUCKET}/parquet/"
```

### 7.2 执行 CTAS

> **注意：** 以下 SQL 中的 `${BUCKET}` 需要手动替换为实际桶名（Athena 控制台不会自动展开 shell 变量）。

```sql
CREATE TABLE alb_logs.alb_logs_parquet
WITH (
  external_location = 's3://${BUCKET}/parquet/',
  format = 'PARQUET',
  parquet_compression = 'SNAPPY',
  partitioned_by = ARRAY['year', 'month', 'day', 'hour', 'minute']
)
AS SELECT
  type, time, elb, client_ip, client_port,
  target_ip, target_port,
  request_processing_time, target_processing_time, response_processing_time,
  elb_status_code, target_status_code,
  received_bytes, sent_bytes,
  request_verb, request_url, request_proto,
  user_agent, ssl_cipher, ssl_protocol,
  target_group_arn, trace_id, domain_name,
  chosen_cert_arn, matched_rule_priority,
  request_creation_time, actions_executed,
  redirect_url, lambda_error_reason,
  target_port_list, target_status_code_list,
  classification, classification_reason, conn_trace_id,
  year, month, day, hour, minute
FROM alb_logs.alb_logs_raw;
```

### 7.3 重建为 External Table

CTAS 创建的是 managed table，不适合后续增量写入。需要 DROP 后重建：

```sql
-- 只删元数据，不删 S3 上的 Parquet 文件
DROP TABLE alb_logs.alb_logs_parquet;

-- 重建为 External Table（不使用 Partition Projection!）
-- 注意：${BUCKET} 需要手动替换为实际桶名
CREATE EXTERNAL TABLE alb_logs.alb_logs_parquet (
  type string, time string, elb string,
  client_ip string, client_port int,
  target_ip string, target_port int,
  request_processing_time double,
  target_processing_time double,
  response_processing_time double,
  elb_status_code int, target_status_code string,
  received_bytes bigint, sent_bytes bigint,
  request_verb string, request_url string, request_proto string,
  user_agent string, ssl_cipher string, ssl_protocol string,
  target_group_arn string, trace_id string, domain_name string,
  chosen_cert_arn string, matched_rule_priority string,
  request_creation_time string, actions_executed string,
  redirect_url string, lambda_error_reason string,
  target_port_list string, target_status_code_list string,
  classification string, classification_reason string,
  conn_trace_id string
)
PARTITIONED BY (`year` string, `month` string, `day` string, `hour` string, `minute` string)
STORED AS PARQUET
LOCATION 's3://${BUCKET}/parquet/'
TBLPROPERTIES ('parquet.compression' = 'SNAPPY');

-- 注册已有分区
MSCK REPAIR TABLE alb_logs.alb_logs_parquet;
```

### 7.4 验证

```sql
SELECT COUNT(*) FROM alb_logs.alb_logs_parquet;
-- 应该与源表 COUNT(*) 一致
```

---

## 8. Lambda 2: 增量 ETL

### 8.1 功能说明

每 5 分钟由 EventBridge 触发，执行以下步骤：
1. 检查上一个 5 分钟窗口的源分区是否有数据（无数据则跳过，零 Athena 费用）
2. `ALTER TABLE ADD PARTITION` 注册源表新分区
3. 删除目标分区的旧 Parquet 文件（幂等覆盖写入）
4. `INSERT INTO ... SELECT ... WHERE minute=上一窗口`（Athena 自动注册 Parquet 目标分区）

### 8.2 Lambda 代码

创建文件 `lambda/hourly-etl/lambda_function.py`：

```python
"""
增量 ETL Lambda
每 5 分钟触发，将上一个 5 分钟窗口的原始日志分区通过 Athena INSERT INTO 转为 Parquet。
先删除目标分区已有的 Parquet 文件（避免重复），再执行 INSERT INTO。
"""
import os
import time
from datetime import datetime, timedelta, timezone
import boto3

BUCKET = os.environ.get('BUCKET', 'your-bucket-name')
DATABASE = os.environ.get('DATABASE', 'alb_logs')
WORKGROUP = os.environ.get('WORKGROUP', 'primary')


def lambda_handler(event, context):
    athena = boto3.client('athena')
    s3 = boto3.client('s3')

    # 计算上一个 5 分钟窗口
    now = datetime.now(timezone.utc)
    prev_window = now - timedelta(minutes=5)
    year = prev_window.strftime('%Y')
    month = prev_window.strftime('%m')
    day = prev_window.strftime('%d')
    hour = prev_window.strftime('%H')
    minute = str(int(prev_window.strftime('%M')) // 5 * 5).zfill(2)

    print(f"处理分区: year={year}/month={month}/day={day}"
          f"/hour={hour}/minute={minute}")

    # 1. 检查源分区是否有数据
    prefix = (f"hourly-raw/year={year}/month={month}"
              f"/day={day}/hour={hour}/minute={minute}/")
    resp = s3.list_objects_v2(Bucket=BUCKET, Prefix=prefix, MaxKeys=1)
    if resp.get('KeyCount', 0) == 0:
        print("源分区无数据，跳过")
        return {'statusCode': 200, 'message': 'no data'}

    # 2. 注册源表分区
    add_part_sql = (
        f"ALTER TABLE {DATABASE}.alb_logs_raw ADD IF NOT EXISTS "
        f"PARTITION (year='{year}', month='{month}', "
        f"day='{day}', hour='{hour}', minute='{minute}') "
        f"LOCATION 's3://{BUCKET}/{prefix}'"
    )
    _run_athena_query(athena, add_part_sql)
    print("源表分区已注册")

    # 3. 清理目标分区已有的 Parquet（幂等）
    dest_prefix = (f"parquet/year={year}/month={month}"
                   f"/day={day}/hour={hour}/minute={minute}/")
    _delete_s3_prefix(s3, BUCKET, dest_prefix)

    # 4. 执行 Athena INSERT INTO
    sql = f"""
    INSERT INTO {DATABASE}.alb_logs_parquet
    SELECT
      type, time, elb, client_ip, client_port,
      target_ip, target_port,
      request_processing_time, target_processing_time,
      response_processing_time,
      elb_status_code, target_status_code,
      received_bytes, sent_bytes,
      request_verb, request_url, request_proto,
      user_agent, ssl_cipher, ssl_protocol,
      target_group_arn, trace_id, domain_name,
      chosen_cert_arn, matched_rule_priority,
      request_creation_time, actions_executed,
      redirect_url, lambda_error_reason,
      target_port_list, target_status_code_list,
      classification, classification_reason,
      conn_trace_id,
      year, month, day, hour, minute
    FROM {DATABASE}.alb_logs_raw
    WHERE year='{year}' AND month='{month}'
      AND day='{day}' AND hour='{hour}'
      AND minute='{minute}'
    """

    qid = _run_athena_query(athena, sql)
    print(f"Athena query {qid} 完成")
    return {
        'statusCode': 200,
        'partition': f"{year}/{month}/{day}/{hour}/{minute}",
    }


def _delete_s3_prefix(s3, bucket, prefix):
    """删除 S3 前缀下的所有对象"""
    paginator = s3.get_paginator('list_objects_v2')
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        objects = page.get('Contents', [])
        if objects:
            s3.delete_objects(
                Bucket=bucket,
                Delete={'Objects': [{'Key': o['Key']} for o in objects]},
            )
            print(f"已删除 {len(objects)} 个文件: {prefix}")


def _run_athena_query(athena, sql):
    """执行 Athena 查询并等待完成"""
    resp = athena.start_query_execution(
        QueryString=sql, WorkGroup=WORKGROUP
    )
    qid = resp['QueryExecutionId']
    while True:
        time.sleep(2)
        status = athena.get_query_execution(QueryExecutionId=qid)
        state = status['QueryExecution']['Status']['State']
        if state == 'SUCCEEDED':
            return qid
        if state in ('FAILED', 'CANCELLED'):
            reason = status['QueryExecution']['Status'].get(
                'StateChangeReason', ''
            )
            raise RuntimeError(f"Athena query failed: {reason}")
```

### 8.3 IAM 权限策略

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:ListBucket"],
      "Resource": [
        "arn:aws:s3:::${BUCKET}",
        "arn:aws:s3:::${BUCKET}/*"
      ]
    },
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:DeleteObject"],
      "Resource": "arn:aws:s3:::${BUCKET}/parquet/*"
    },
    {
      "Effect": "Allow",
      "Action": ["s3:PutObject", "s3:GetObject", "s3:GetBucketLocation"],
      "Resource": [
        "arn:aws:s3:::${BUCKET}/athena-results/*",
        "arn:aws:s3:::${BUCKET}"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "athena:StartQueryExecution",
        "athena:GetQueryExecution",
        "athena:GetQueryResults"
      ],
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": ["glue:GetTable", "glue:GetPartitions", "glue:GetDatabase",
                  "glue:BatchCreatePartition", "glue:CreatePartition"],
      "Resource": "*"
    },
    {
      "Effect": "Allow",
      "Action": ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"],
      "Resource": "arn:aws:logs:${REGION}:${ACCOUNT_ID}:*"
    }
  ]
}
```

### 8.4 部署命令

```bash
# 创建 IAM Role（复用 trust policy）
aws iam create-role \
  --role-name alb-log-hourly-etl-role \
  --assume-role-policy-document file://lambda-trust-policy.json

aws iam put-role-policy \
  --role-name alb-log-hourly-etl-role \
  --policy-name etl-access \
  --policy-document file://hourly-etl-policy.json

# 打包并创建 Lambda
cd lambda/hourly-etl
zip -j /tmp/hourly-etl.zip lambda_function.py

sleep 10

aws lambda create-function \
  --function-name alb-log-hourly-etl \
  --runtime python3.12 \
  --handler lambda_function.lambda_handler \
  --role "arn:aws:iam::${ACCOUNT_ID}:role/alb-log-hourly-etl-role" \
  --zip-file fileb:///tmp/hourly-etl.zip \
  --timeout 300 \
  --memory-size 128 \
  --environment "Variables={BUCKET=${BUCKET},DATABASE=${ATHENA_DB},WORKGROUP=${ATHENA_WORKGROUP}}"
```

### 8.5 配置 EventBridge 定时触发

```bash
# 创建每 5 分钟规则
aws events put-rule \
  --name alb-log-hourly-etl-schedule \
  --schedule-expression "rate(5 minutes)" \
  --state ENABLED

# 授权 EventBridge 调用 Lambda
aws lambda add-permission \
  --function-name alb-log-hourly-etl \
  --statement-id eventbridge-invoke \
  --action lambda:InvokeFunction \
  --principal events.amazonaws.com \
  --source-arn "arn:aws:events:${REGION}:${ACCOUNT_ID}:rule/alb-log-hourly-etl-schedule"

# 设置目标
aws events put-targets \
  --rule alb-log-hourly-etl-schedule \
  --targets "Id=alb-log-hourly-etl,Arn=arn:aws:lambda:${REGION}:${ACCOUNT_ID}:function:alb-log-hourly-etl"
```

---

## 9. QuickSight 配置

### 9.1 授权 QuickSight 访问 S3 桶

**这一步极其重要！** QuickSight 有独立的服务角色，需要显式授权 S3 桶访问。

在 QuickSight 控制台操作：
1. 右上角 → Manage QuickSight → Security & permissions
2. QuickSight access to AWS services → Manage
3. Amazon S3 → 勾选你的桶 `${BUCKET}`（同时勾选 Athena Workgroup 写入权限）

或者通过 CLI 更新 `AWSQuickSightS3Policy`，在 Statement 中添加：

```json
{
  "Action": ["s3:ListBucket"],
  "Effect": "Allow",
  "Resource": ["arn:aws:s3:::${BUCKET}"]
},
{
  "Action": ["s3:GetObject", "s3:GetObjectVersion"],
  "Effect": "Allow",
  "Resource": ["arn:aws:s3:::${BUCKET}/*"]
},
{
  "Action": ["s3:ListBucketMultipartUploads", "s3:GetBucketLocation"],
  "Effect": "Allow",
  "Resource": ["arn:aws:s3:::${BUCKET}"]
},
{
  "Effect": "Allow",
  "Action": ["s3:PutObject", "s3:AbortMultipartUpload", "s3:ListMultipartUploadParts"],
  "Resource": ["arn:aws:s3:::${BUCKET}/*"]
}
```

### 9.2 创建 DataSource

```bash
QS_USER_ARN="arn:aws:quicksight:${REGION}:${ACCOUNT_ID}:user/default/<YOUR_QS_USERNAME>"

aws quicksight create-data-source \
  --aws-account-id ${ACCOUNT_ID} \
  --data-source-id alb-logs-athena \
  --name "ALB Logs Athena" \
  --type ATHENA \
  --data-source-parameters '{"AthenaParameters":{"WorkGroup":"primary"}}' \
  --permissions "[{
    \"Principal\":\"${QS_USER_ARN}\",
    \"Actions\":[
      \"quicksight:DescribeDataSource\",
      \"quicksight:DescribeDataSourcePermissions\",
      \"quicksight:PassDataSource\",
      \"quicksight:UpdateDataSource\",
      \"quicksight:DeleteDataSource\",
      \"quicksight:UpdateDataSourcePermissions\"
    ]
  }]"
```

### 9.3 创建 DataSet (Direct Query)

建议使用 boto3 脚本创建（参数较多）。关键配置：

- `ImportMode`: 必须设为 `DIRECT_QUERY`
- `PhysicalTableMap`: 指向 `alb_logs.alb_logs_parquet`
- `DataTransforms`: 将 `time` 字段从 STRING 转为 DATETIME

```python
# 核心参数
qs.create_data_set(
    AwsAccountId=ACCOUNT_ID,
    DataSetId='alb-logs-parquet',
    Name='ALB Logs Parquet',
    PhysicalTableMap={
        'alb-logs-table': {
            'RelationalTable': {
                'DataSourceArn': 'arn:aws:quicksight:...:datasource/alb-logs-athena',
                'Catalog': 'AwsDataCatalog',
                'Schema': 'alb_logs',
                'Name': 'alb_logs_parquet',
                'InputColumns': [
                    # ... 所有列定义
                ],
            }
        }
    },
    LogicalTableMap={
        'alb-logs-logical': {
            'Alias': 'ALB Logs',
            'Source': {'PhysicalTableId': 'alb-logs-table'},
            'DataTransforms': [{
                'CastColumnTypeOperation': {
                    'ColumnName': 'time',
                    'NewColumnType': 'DATETIME',
                    'Format': "yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'",
                }
            }],
        }
    },
    ImportMode='DIRECT_QUERY',
    Permissions=[...],
)
```

### 9.4 创建 Analysis 和 Dashboard

通过 `create_analysis` API 使用 Definition 方式创建，包含以下 5 个可视化：

| 图表 | 类型 | X 轴 / 分类 | Y 轴 / 值 |
|------|------|------------|----------|
| 请求量趋势 | LineChart | time (MINUTE) | COUNT(elb_status_code) |
| HTTP 状态码分布 | PieChart | toString(elb_status_code) | COUNT |
| Top 请求路径 | BarChart (水平) | request_url | COUNT (Top 10) |
| 客户端 IP 分布 | BarChart (水平) | client_ip | COUNT (Top 10) |
| 平均响应时间 | LineChart | time (MINUTE) | AVG(target_processing_time) |

> 注意：`elb_status_code` 是 INTEGER 类型，用于 PieChart 分类维度时需要
> 用 CalculatedField `toString({elb_status_code})` 转为 STRING。

### 9.5 发布 Dashboard

```bash
# 创建 Dashboard 后必须执行此步，否则用户看不到
aws quicksight update-dashboard-published-version \
  --aws-account-id ${ACCOUNT_ID} \
  --dashboard-id alb-logs-dashboard \
  --version-number 1
```

---

## 10. 验证与测试

### 10.1 端到端测试

```bash
# 1. 发送请求产生日志
curl http://你的ALB地址/

# 2. 等待 ~5 分钟（ALB 写入日志周期）

# 3. 检查分区路由 Lambda 是否触发
aws logs tail /aws/lambda/alb-log-partition-router --since 10m

# 4. 检查 hourly-raw/ 下是否有新文件
aws s3 ls s3://${BUCKET}/hourly-raw/ --recursive | tail -5

# 5. 手动触发增量 ETL（或等待 5 分钟让 EventBridge 自动触发）
aws lambda invoke --function-name alb-log-hourly-etl --payload '{}' /tmp/result.json
cat /tmp/result.json

# 6. 验证 Parquet 表数据
# 在 Athena 控制台执行:
SELECT COUNT(*) FROM alb_logs.alb_logs_parquet;

# 7. 刷新 QuickSight Dashboard
```


