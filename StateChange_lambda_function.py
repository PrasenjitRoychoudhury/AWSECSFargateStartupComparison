# file: lambda_function.py
import json
import logging
import boto3
import os

logger = logging.getLogger()
logger.setLevel(logging.INFO)

dynamodb = boto3.client("dynamodb")
TABLE_NAME = os.getenv("DDB_TABLE", "ecs-task-start-log")

def lambda_handler(event, context):
    """
    Triggered by EventBridge ECS Task State Change events.
    Logs state transitions and updates DynamoDB with timestamps per taskArn.
    """
    detail = event.get("detail", {})
    task_arn = detail.get("taskArn", "unknown-taskArn")
    last_status = detail.get("lastStatus", "unknown-status")
    updated_at = detail.get("updatedAt") or event.get("time")

    # Human-readable log
    logger.info(f"[ECS STATE] {task_arn} -> {last_status} at {updated_at}")

    # Structured log
    structured = {
        "event": "ECS_TASK_STATE_CHANGE",
        "taskArn": task_arn,
        "lastStatus": last_status,
        "updatedAt": updated_at,
        "clusterArn": detail.get("clusterArn"),
        "group": detail.get("group"),
        "startedBy": detail.get("startedBy"),
        "eventId": event.get("id"),
        "region": event.get("region"),
    }
    logger.info(json.dumps(structured))

    # Map ECS states to DynamoDB column names
    status_field_map = {
        "PROVISIONING": "provisioningAt",
        "PENDING": "pendingAt",
        "RUNNING": "runningAt",
        "STOPPED": "stoppedAt"
    }

    if last_status in status_field_map:
        attr_name = status_field_map[last_status]
        try:
            dynamodb.update_item(
                TableName=TABLE_NAME,
                Key={"taskArn": {"S": task_arn}},
                UpdateExpression=f"SET {attr_name} = :t",
                ExpressionAttributeValues={":t": {"S": updated_at}},
            )
            logger.info(json.dumps({
                "event": "DDB_UPDATE_SUCCESS",
                "taskArn": task_arn,
                "field": attr_name,
                "timestamp": updated_at
            }))
        except Exception as e:
            logger.error(json.dumps({
                "event": "DDB_UPDATE_FAILED",
                "taskArn": task_arn,
                "error": str(e)
            }))

    return {
        "ok": True,
        "taskArn": task_arn,
        "lastStatus": last_status,
        "updatedAt": updated_at
    }
