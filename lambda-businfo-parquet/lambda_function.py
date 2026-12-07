"""Hourly refresh of Glue businfo partitions + businfo_parquet snapshot.

1) MSCK REPAIR TABLE businfo — discover new YYYY/MM/DD/HH partitions on S3
2) DROP + CTAS businfo_parquet — non-partitioned Parquet for Context ExecuteSql
"""
from __future__ import annotations

import logging
import os
import time
from typing import Any

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

REGION = os.environ.get("AWS_REGION") or os.environ.get("BEDROCK_REGION") or "us-west-2"
DATABASE = os.environ.get("GLUE_DATABASE", "businfo")
SOURCE_TABLE = os.environ.get("SOURCE_TABLE", "businfo")
QUERY_TABLE = os.environ.get("QUERY_TABLE", "businfo_parquet")
BUCKET = os.environ["S3_BUCKET"]
ATHENA_OUTPUT = os.environ.get(
    "ATHENA_OUTPUT",
    f"s3://aws-athena-query-results-{os.environ.get('ACCOUNT_ID', '')}-{REGION}/",
).rstrip("/") + "/"
WORKGROUP = os.environ.get("ATHENA_WORKGROUP", "primary")
POLL_SEC = float(os.environ.get("ATHENA_POLL_SEC", "1.0"))
TIMEOUT_SEC = int(os.environ.get("ATHENA_TIMEOUT_SEC", "240"))

athena = boto3.client("athena", region_name=REGION)
s3 = boto3.client("s3", region_name=REGION)


def _run_athena(sql: str) -> str:
    qid = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": DATABASE},
        ResultConfiguration={"OutputLocation": ATHENA_OUTPUT},
        WorkGroup=WORKGROUP,
    )["QueryExecutionId"]
    deadline = time.time() + TIMEOUT_SEC
    while time.time() < deadline:
        status = athena.get_query_execution(QueryExecutionId=qid)["QueryExecution"][
            "Status"
        ]
        state = status["State"]
        if state == "SUCCEEDED":
            return qid
        if state in ("FAILED", "CANCELLED"):
            raise RuntimeError(status.get("StateChangeReason") or state)
        time.sleep(POLL_SEC)
    raise TimeoutError(f"Athena query timed out: {qid}")


def _clear_parquet_prefix() -> int:
    deleted = 0
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=BUCKET, Prefix=f"{QUERY_TABLE}/"):
        objs = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        if not objs:
            continue
        s3.delete_objects(Bucket=BUCKET, Delete={"Objects": objs})
        deleted += len(objs)
    return deleted


def refresh_snapshot() -> dict[str, Any]:
    ext_location = f"s3://{BUCKET}/{QUERY_TABLE}/"
    logger.info("MSCK REPAIR TABLE %s.%s", DATABASE, SOURCE_TABLE)
    _run_athena(f"MSCK REPAIR TABLE {SOURCE_TABLE}")

    logger.info("Refreshing %s via DROP + CTAS", QUERY_TABLE)
    _run_athena(f"DROP TABLE IF EXISTS {QUERY_TABLE}")
    deleted = _clear_parquet_prefix()
    logger.info("Cleared %s S3 object(s) under %s/", deleted, QUERY_TABLE)

    _run_athena(
        f"""
        CREATE TABLE {QUERY_TABLE}
        WITH (
          format = 'PARQUET',
          external_location = '{ext_location}'
        ) AS
        SELECT timestamp, routeid, remainseatcnt, plateno, predicttime,
               partition_0, partition_1, partition_2, partition_3
        FROM {SOURCE_TABLE}
        """.strip()
    )

    count_qid = _run_athena(f"SELECT COUNT(*) AS c FROM {QUERY_TABLE}")
    rows = athena.get_query_results(QueryExecutionId=count_qid)["ResultSet"]["Rows"]
    total = rows[1]["Data"][0].get("VarCharValue") if len(rows) > 1 else None
    return {
        "database": DATABASE,
        "source_table": SOURCE_TABLE,
        "query_table": QUERY_TABLE,
        "s3_location": ext_location,
        "deleted_objects": deleted,
        "row_count": total,
    }


def handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    try:
        result = refresh_snapshot()
        logger.info("businfo_parquet refresh ok: %s", result)
        return {"ok": True, **result}
    except ClientError as e:
        logger.exception("AWS error during parquet refresh: %s", e)
        raise
    except Exception:
        logger.exception("parquet refresh failed")
        raise
