# SQS → Lambda → SNS Order Processing Pipeline

A serverless order processing pipeline built on AWS. A producer sends order messages to an SQS queue, Lambda automatically processes them, and SNS fans out notifications to email and downstream queues.

---

## Architecture Overview

```
Producer (App / Console)
        │
        ▼
  [ OrderQueue ]  ──────────────────────────────► [ OrderDLQ ]
  (SQS Standard)   (after 3 failed attempts)      (dead-letter)
        │
        │  Event Source Mapping (AWS-managed polling)
        ▼
  [ Lambda Function ]
        │
        ├──► [ OrderNotifications ] (SNS) ──► Email (your inbox)
        │         business events                └──► [ ProcessedOrders ] (SQS)
        │         success only                        downstream fulfillment
        │
        └──► [ OrderAlerts ] (SNS) ──────────► Email (your inbox)
                  ops visibility                    (filter: status=FAILED optional)
                  success + failure
```

---

## AWS Services Used

| Service | Role |
|---------|------|
| **SQS** | Durable inbound queue; buffers order messages; triggers Lambda |
| **Lambda** | Serverless compute; processes each order; publishes result to SNS |
| **SNS** | Notification broker; fans processed-order events out to subscribers |
| **IAM** | Execution role granting Lambda least-privilege permissions |
| **CloudWatch** | Log storage; monitor Lambda invocations and errors |

---

## Queues & Topics Created

| Resource | Type | Purpose |
|----------|------|---------|
| `OrderDLQ` | SQS Standard | Receives messages Lambda fails to process after 3 attempts |
| `OrderQueue` | SQS Standard | Main inbound queue; triggers Lambda via event source mapping |
| `ProcessedOrders` | SQS Standard | Downstream queue; receives processed order events from SNS |
| `OrderNotifications` | SNS Standard | Business events topic — success only |
| `OrderAlerts` | SNS Standard | Ops alerts topic — success AND failure |

---

## Step-by-Step Setup

### 1. IAM — Create Lambda Execution Role

Lambda needs an IAM role to read SQS, publish to SNS, and write CloudWatch logs.

1. Go to **IAM → Roles → Create role**
2. Trusted entity: `AWS Service → Lambda`
3. Attach these managed policies:

| Policy | Purpose |
|--------|---------|
| `AWSLambdaSQSQueueExecutionRole` | Read & delete SQS messages + CloudWatch logs |
| `AmazonSNSFullAccess` | Publish to SNS topics |

4. Name the role: `OrderProcessorLambdaRole_SQS_SNS`
5. Click **Create role**

---

### 2. SQS — Create OrderDLQ (Dead-Letter Queue)

Create the DLQ **first** because the main queue references it.

1. Go to **SQS → Create queue**

| Field | Value |
|-------|-------|
| Type | Standard |
| Name | `OrderDLQ` |
| Visibility timeout | 30 seconds |
| Message retention | 4 days |

2. Click **Create queue**

---

### 3. SQS — Create OrderQueue (Main Queue)

1. Go to **SQS → Create queue**

| Field | Value |
|-------|-------|
| Type | Standard |
| Name | `OrderQueue` |
| Visibility timeout | 30 seconds |
| Message retention | 4 days |

2. Scroll to **Dead-letter queue → Enabled**

| Field | Value |
|-------|-------|
| Choose queue | `OrderDLQ` |
| Maximum receives | `3` |

3. Click **Create queue**

> When Lambda fails to process a message 3 times, SQS automatically moves it to `OrderDLQ` so it is never lost.

---

### 4. SNS — Create Topics

#### OrderNotifications (Business Events)

1. Go to **SNS → Topics → Create topic**

| Field | Value |
|-------|-------|
| Type | Standard |
| Name | `OrderNotifications` |

2. After creation, **copy the Topic ARN** — set it as `SNS_TOPIC_ARN` in Lambda env vars.

#### OrderAlerts (Ops Visibility)

1. Go to **SNS → Topics → Create topic**

| Field | Value |
|-------|-------|
| Type | Standard |
| Name | `OrderAlerts` |

2. After creation, **copy the Topic ARN** — set it as `ALERT_SNS_TOPIC_ARN` in Lambda env vars.

---

### 5. SNS — Subscribe Email to Both Topics

#### Subscribe to OrderAlerts (operational alerts)

1. Open **OrderAlerts → Create subscription**

| Field | Value |
|-------|-------|
| Protocol | Email |
| Endpoint | your-email@example.com |

2. Check your inbox and click **Confirm subscription**

**Optional — receive only failure alerts:**

Go to OrderAlerts → Subscriptions → click your subscription → Edit → Subscription filter policy:

```json
{
  "status": ["FAILED"]
}
```

#### Subscribe to OrderNotifications (business events)

1. Open **OrderNotifications → Create subscription**

| Field | Value |
|-------|-------|
| Protocol | Email |
| Endpoint | your-email@example.com |

2. Confirm from your inbox.

---

### 6. SQS — Create ProcessedOrders Queue

This queue simulates a downstream fulfillment system consuming processed-order events.

1. Go to **SQS → Create queue**

| Field | Value |
|-------|-------|
| Type | Standard |
| Name | `ProcessedOrders` |

2. Copy the Queue ARN: `arn:aws:sqs:<region>:<account>:ProcessedOrders`

#### Subscribe ProcessedOrders to OrderNotifications

1. Go to **SNS → OrderNotifications → Create subscription**

| Field | Value |
|-------|-------|
| Protocol | Amazon SQS |
| Endpoint | ARN of `ProcessedOrders` |

#### Add SQS Access Policy for SNS

SNS must be allowed to send messages to `ProcessedOrders`. Go to **SQS → ProcessedOrders → Access policy → Edit** and paste:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "AllowSNSPublish",
      "Effect": "Allow",
      "Principal": {
        "Service": "sns.amazonaws.com"
      },
      "Action": "sqs:SendMessage",
      "Resource": "<ProcessedOrders-Queue-ARN>",
      "Condition": {
        "ArnEquals": {
          "aws:SourceArn": "<OrderNotifications-Topic-ARN>"
        }
      }
    }
  ]
}
```

---

### 7. Lambda — Create and Deploy the Function

1. Go to **Lambda → Create function**

| Field | Value |
|-------|-------|
| Author from scratch | selected |
| Function name | `lambda_function` |
| Runtime | Python 3.14 |
| Architecture | x86_64 |
| Execution role | `OrderProcessorLambdaRole_SQS_SNS` |

2. Paste the Lambda code below into the editor and click **Deploy**

#### Lambda Code (`lambda_function.py`)

```python
import json
import os
import boto3

sns_client = boto3.client("sns")

# Business events topic — downstream systems (fulfillment, inventory, etc.)
SNS_TOPIC_ARN = os.environ["SNS_TOPIC_ARN"]

# Operational alerts topic — success/failure visibility for operators.
# Optional: if not set, alerts are skipped and only CloudWatch logs are written.
ALERT_SNS_TOPIC_ARN = os.environ.get("ALERT_SNS_TOPIC_ARN")


def _publish_alert(status: str, subject: str, payload: dict) -> None:
    """Publish a success or failure alert to the ops alert topic.
    status must be 'SUCCESS' or 'FAILED' — used as an SNS filter attribute.
    """
    if not ALERT_SNS_TOPIC_ARN:
        return
    sns_client.publish(
        TopicArn=ALERT_SNS_TOPIC_ARN,
        Subject=subject,
        Message=json.dumps(payload),
        MessageAttributes={
            "status": {
                "DataType": "String",
                "StringValue": status,
            }
        },
    )


def lambda_handler(event, context):
    """
    Triggered by SQS. Processes each record and publishes results to SNS.
    - Success: publishes order to OrderNotifications + SUCCESS alert to OrderAlerts
    - Failure: publishes FAILED alert to OrderAlerts + returns batchItemFailures
    """
    processed = []
    failed = []

    for record in event["Records"]:
        message_id = record["messageId"]
        try:
            body = json.loads(record["body"])
            order_id  = body.get("orderId", "UNKNOWN")
            customer  = body.get("customer", "Unknown Customer")
            amount    = body.get("amount", 0)

            notification = {
                "orderId":  order_id,
                "customer": customer,
                "amount":   amount,
                "status":   "PROCESSED",
                "message":  f"Order {order_id} for {customer} (${amount}) has been processed.",
            }

            # Publish to business downstream topic
            sns_client.publish(
                TopicArn=SNS_TOPIC_ARN,
                Subject=f"Order Processed: {order_id}",
                Message=json.dumps(notification),
                MessageAttributes={
                    "eventType": {
                        "DataType": "String",
                        "StringValue": "ORDER_PROCESSED",
                    }
                },
            )

            # Publish success alert to ops topic
            _publish_alert(
                status="SUCCESS",
                subject=f"SUCCESS: Order {order_id} processed",
                payload={
                    "status":       "SUCCESS",
                    "orderId":      order_id,
                    "customer":     customer,
                    "amount":       amount,
                    "sqsMessageId": message_id,
                },
            )

            print(f"Published SNS notification for order {order_id}")
            processed.append(message_id)

        except Exception as e:
            print(f"Failed to process message {message_id}: {e}")

            _publish_alert(
                status="FAILED",
                subject=f"FAILED: Message processing error ({message_id})",
                payload={
                    "status":       "FAILED",
                    "sqsMessageId": message_id,
                    "error":        str(e),
                    "rawBody":      record.get("body", ""),
                },
            )

            # Return failed message IDs so SQS retries only those records
            failed.append({"itemIdentifier": message_id})

    print(f"Processed: {len(processed)}, Failed: {len(failed)}")

    if failed:
        return {"batchItemFailures": failed}
    return {"statusCode": 200, "body": f"Processed {len(processed)} message(s)"}
```

#### Set Environment Variables

Go to **Lambda → Configuration → Environment variables → Edit**:

| Key | Value |
|-----|-------|
| `SNS_TOPIC_ARN` | `arn:aws:sns:<region>:<account>:OrderNotifications` |
| `ALERT_SNS_TOPIC_ARN` | `arn:aws:sns:<region>:<account>:OrderAlerts` |

---

### 8. Event Source Mapping — Connect SQS to Lambda

1. Open the Lambda function → click **+ Add trigger**

| Field | Value |
|-------|-------|
| Trigger configuration | SQS |
| SQS queue | `OrderQueue` |
| Batch size | `5` |
| Batch window | `0 seconds` |
| Report batch item failures | **Enabled** |

2. Click **Add** — after a few seconds, SQS appears as a trigger with state `Enabled`

> AWS manages all polling internally. You write only the handler logic.

---

## How It Works Internally

```
SQS polls internally (AWS-managed)
        │  up to 5 messages at a time
        ▼
Lambda invocation
        ├── success  →  SQS deletes those messages automatically
        └── failure  →  messageId returned in batchItemFailures
                            └── SQS retries (up to maxReceiveCount = 3)
                                    └── then moves to OrderDLQ
```

---

## Testing the Pipeline

### Send a Test Message

1. Go to **SQS → OrderQueue → Send and receive messages → Send message**
2. Paste into the message body:

```json
{
  "orderId": "ORD-001",
  "customer": "Jane Doe",
  "amount": 49.99,
  "items": ["Widget A", "Widget B"]
}
```

3. Click **Send message**

### Verify Lambda Invocation

1. Go to **Lambda → Monitor → View CloudWatch logs**
2. Open the latest log stream and check for:

```
Published SNS notification for order ORD-001
Processed: 1, Failed: 0
```

### Verify Email Notification

Check your inbox for an email from `no-reply@sns.amazonaws.com` with the processed order details.

### Verify ProcessedOrders Queue

1. Go to **SQS → ProcessedOrders → Send and receive messages**
2. Click **Poll for messages**
3. You should see a message containing the SNS envelope wrapping the notification JSON.

---

## Key Concepts

| Concept | Description |
|---------|-------------|
| **Event source mapping** | Lambda polls SQS automatically — no polling code needed |
| **Partial batch failure** | Lambda returns failed message IDs; SQS retries only those, not the whole batch |
| **Dead-letter queue** | Messages that fail 3 times land in `OrderDLQ` for investigation |
| **Two SNS topics** | `OrderNotifications` for business events (success only); `OrderAlerts` for ops visibility (success + failure) |
| **SNS filter policy** | Subscribers can filter by `status=FAILED` to receive only failure alerts |

---

## Environment Variables Reference

| Variable | Required | Description |
|----------|----------|-------------|
| `SNS_TOPIC_ARN` | Yes | ARN of `OrderNotifications` topic |
| `ALERT_SNS_TOPIC_ARN` | No | ARN of `OrderAlerts` topic; alerts are skipped if not set |

---

## Cleanup (Avoid Charges)

Delete resources in this order to avoid dependency errors:

```
1. Lambda  →  delete function
2. SQS     →  delete OrderQueue, OrderDLQ, ProcessedOrders
3. SNS     →  delete OrderNotifications, OrderAlerts subscriptions, then topics
4. IAM     →  delete OrderProcessorLambdaRole_SQS_SNS
5. CloudWatch  →  delete log group /aws/lambda/lambda_function
```
