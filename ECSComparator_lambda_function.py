# lambda_function.py
from __future__ import annotations
import os, json, logging, time
from datetime import datetime, timezone
import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger()
logger.setLevel(logging.INFO)

ecs = boto3.client("ecs")
ddb = boto3.client("dynamodb")

# ---------- helpers ----------
def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

def _csv_env(name: str) -> list[str]:
    raw = os.getenv(name, "") or ""
    return [p.strip() for p in raw.split(",") if p.strip()]

def _assign_public_ip() -> str:
    v = (os.getenv("ASSIGN_PUBLIC_IP", "ENABLED") or "").strip().lower()
    if v in ("true", "enabled", "yes", "1"):  return "ENABLED"
    if v in ("false", "disabled", "no", "0"): return "DISABLED"
    return "ENABLED"

def _put_ack_to_ddb(table: str, item: dict, retries: int = 3) -> None:
    """
    item: { taskArn, issuedAt, acknowledgedAt, variant, cluster, group, lambdaRequestId }
    Writes exactly one row keyed by taskArn.
    """
    latency_ms = _diff_ms(item.get("issuedAt"), item.get("acknowledgedAt"))
    ddb_item = {
        "taskArn":         {"S": item["taskArn"]},
        "issuedAt":        {"S": item["issuedAt"]},
        "acknowledgedAt":  {"S": item["acknowledgedAt"]},
        "variant":         {"S": item.get("variant", "")},
        "cluster":         {"S": item.get("cluster", "")},
        "grp":             {"S": item.get("group", "")},
        "lambdaRequestId": {"S": item.get("lambdaRequestId", "")},
    }
    if latency_ms is not None:
        ddb_item["latencyMs"] = {"N": str(latency_ms)}

    last_err = None
    for attempt in range(1, retries + 1):
        try:
            ddb.put_item(TableName=table, Item=ddb_item)
            return
        except Exception as e:
            last_err = e
            # simple backoff
            time.sleep(min(0.2 * attempt, 1.0))
    # log but don't fail the whole invocation
    logger.error(json.dumps({
        "event": "DDB_PUT_FAILED",
        "table": table,
        "error": str(last_err),
        "itemTaskArn": item.get("taskArn"),
    }))

def _diff_ms(start_iso: str | None, end_iso: str | None) -> int | None:
    try:
        if not start_iso or not end_iso: return None
        s = datetime.fromisoformat(start_iso.replace("Z","+00:00"))
        e = datetime.fromisoformat(end_iso.replace("Z","+00:00"))
        return int((e - s).total_seconds() * 1000)
    except Exception:
        return None

def _run_one_variant(context, *, variant: str, task_def: str, capacity_provider: str):
    """
    Start one task variant, emit logs, and write ACK to DynamoDB.
    """
    ddb_table = os.getenv("DDB_TABLE", "ecs-task-start-log")
    cluster = os.getenv("CLUSTER", "").strip() or None
    if not cluster:
        msg = {"event":"CONFIG_ERROR","missing":["cluster"],"hint":"Set CLUSTER env to your ECS cluster name/ARN."}
        logger.error(json.dumps(msg))
        return {"ok": False, "variant": variant, "error": msg}

    subnets = _csv_env("SUBNETS")
    sgs     = _csv_env("SECURITY_GROUPS")
    count   = int(os.getenv("DESIRED_COUNT", "1") or "1")
    platform_version = os.getenv("PLATFORM_VERSION", "LATEST").strip() or "LATEST"
    started_by = os.getenv("STARTED_BY", "LambdaRunTask").strip() or "LambdaRunTask"
    service_name = os.getenv("SERVICE_NAME", "LambdaManualRun").strip() or "LambdaManualRun"
    group = f"{service_name}_custom-{variant}"

    params = {
        "cluster": cluster,
        "taskDefinition": task_def,
        "count": count,
        "networkConfiguration": {
            "awsvpcConfiguration": {
                "subnets": subnets,
                "securityGroups": sgs,
                "assignPublicIp": _assign_public_ip(),
            }
        },
        "platformVersion": platform_version,
        "startedBy": started_by,
        "group": group,
        "enableExecuteCommand": False,
        "capacityProviderStrategy": [{"capacityProvider": capacity_provider, "weight": 1}],
    }

    issued_at = _utc_now()
    request_id = getattr(context, "aws_request_id", "unknown")

    # ISSUED log
    logger.info(json.dumps({
        "event": "ECS_TASK_START_ISSUED",
        "issuedAt": issued_at,
        "lambdaRequestId": request_id,
        "variant": variant,
        "cluster": cluster,
        "taskDefinition": task_def,
        "group": group,
        "count": count,
        "capacityProvider": capacity_provider,
        "platformVersion": platform_version,
        "subnetsCount": len(subnets),
        "sgCount": len(sgs),
    }))

    # ECS call
    try:
        resp = ecs.run_task(**params)
    except ClientError as e:
        logger.error(json.dumps({
            "event": "ECS_TASK_START_CLIENTERROR",
            "issuedAt": issued_at,
            "lambdaRequestId": request_id,
            "variant": variant,
            "error": str(e),
            "response": getattr(e, "response", None),
        }))
        raise
    except Exception as e:
        logger.error(json.dumps({
            "event": "ECS_TASK_START_EXCEPTION",
            "issuedAt": issued_at,
            "lambdaRequestId": request_id,
            "variant": variant,
            "error": str(e),
        }))
        raise

    # Failures
    for f in resp.get("failures", []):
        logger.error(json.dumps({
            "event": "ECS_TASK_START_FAILURE",
            "issuedAt": issued_at,
            "lambdaRequestId": request_id,
            "variant": variant,
            "arn": f.get("arn"),
            "reason": f.get("reason"),
            "detail": f.get("detail"),
        }))

    # ACK + DDB write
    task_arns = []
    for t in resp.get("tasks", []):
        task_arn = t["taskArn"]
        task_arns.append(task_arn)
        ack_time = _utc_now()

        ack_payload = {
            "event": "ECS_TASK_START_ACK",
            "taskArn": task_arn,
            "issuedAt": issued_at,
            "acknowledgedAt": ack_time,
            "variant": variant,
            "cluster": cluster,
            "group": group,
            "lambdaRequestId": request_id,
        }

        logger.info(json.dumps(ack_payload))
        _put_ack_to_ddb(ddb_table, ack_payload)

    return {"ok": True, "variant": variant, "issuedAt": issued_at, "taskArns": task_arns, "failures": resp.get("failures", [])}

# ---------- handler ----------
def lambda_handler(event, context):
    """
    Runs ALL configured variants sequentially: x86 -> x86spot -> arm64 -> arm64spot.
    Skips any variant whose TASK_DEFINITION_* env is missing.
    """
    variants_cfg = [
        ("x86",       os.getenv("TASK_DEFINITION_X86", "").strip(),        "FARGATE"),
        ("x86spot",   os.getenv("TASK_DEFINITION_X86_SPOT", "").strip(),   "FARGATE_SPOT"),
        ("arm64",     os.getenv("TASK_DEFINITION_ARM64", "").strip(),      "FARGATE"),
        ("arm64spot", os.getenv("TASK_DEFINITION_ARM64_SPOT", "").strip(), "FARGATE_SPOT"),
    ]

    results = []
    for variant, task_def, cp in variants_cfg:
        if not task_def:
            logger.warning(json.dumps({
                "event": "VARIANT_SKIPPED",
                "variant": variant,
                "reason": "No task definition set in env",
                "expectedEnv": {
                    "x86": "TASK_DEFINITION_X86",
                    "x86spot": "TASK_DEFINITION_X86_SPOT",
                    "arm64": "TASK_DEFINITION_ARM64",
                    "arm64spot": "TASK_DEFINITION_ARM64_SPOT",
                }[variant]
            }))
            continue

        res = _run_one_variant(context, variant=variant, task_def=task_def, capacity_provider=cp)
        results.append(res)

    return {
        "ok": all(r.get("ok") for r in results) if results else False,
        "variantsRun": [r.get("variant") for r in results],
        "details": results,
    }
