"""
增量 ETL Lambda
每 5 分钟触发，将上一个 5 分钟窗口的原始日志分区通过 Athena INSERT INTO 转为 Parquet。
先删除目标分区已有的 Parquet 文件（避免重复），再执行 INSERT INTO。
"""
import os
import time
from datetime import datetime, timedelta, timezone
import boto3

BUCKET = os.environ['BUCKET']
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

    # 2. 注册源表分区（文件由 partition-router Lambda 写入，Glue 不感知）
    add_part_sql = (
        f"ALTER TABLE {DATABASE}.alb_logs_raw ADD IF NOT EXISTS "
        f"PARTITION (year='{year}', month='{month}', "
        f"day='{day}', hour='{hour}', minute='{minute}') "
        f"LOCATION 's3://{BUCKET}/{prefix}'"
    )
    _run_athena_query(athena, add_part_sql)
    print("源表分区已注册")

    # 3. 清理目标分区已有的 Parquet（避免重复）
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
