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

# 只处理 elasticloadbalancing 目录下的 .log.gz 文件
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
