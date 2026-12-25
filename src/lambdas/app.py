"""Independent Lambda handlers for the serverless order workflow."""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone, timedelta
from decimal import Decimal, ROUND_HALF_UP
from typing import Any
from urllib.parse import unquote

import boto3
from botocore.exceptions import ClientError

ddb = boto3.resource("dynamodb")
s3 = boto3.client("s3")
orders = ddb.Table(os.environ.get("ORDERS_TABLE", "Orders"))
customers = ddb.Table(os.environ.get("CUSTOMERS_TABLE", "Customers"))
products = ddb.Table(os.environ.get("PRODUCTS_TABLE", "Products"))
order_items = ddb.Table(os.environ.get("ORDER_ITEMS_TABLE", "OrderItems"))
inventory_ledger = ddb.Table(os.environ.get("INVENTORY_LEDGER_TABLE", "InventoryLedger"))
reports_bucket = os.environ.get("REPORTS_BUCKET", "")


class PaymentTransientError(Exception):
    """A retryable simulated payment outage."""


class PaymentPermanentError(Exception):
    """A non-retryable simulated payment decline."""


class InventoryTransientError(Exception):
    """A retryable DynamoDB transaction conflict or throttle."""


def _now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _money(value: Any) -> Decimal:
    return Decimal(str(value)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def _get_order_id(event: dict) -> str:
    order = event.get("order", {})
    return str(order.get("orderId", "")).strip() if isinstance(order, dict) else ""


def _save_status(order_id: str, status: str, **values: Any) -> None:
    if not order_id:
        return
    expr_values: dict[str, Any] = {":status": status, ":processedAt": _now()}
    assignments = ["#status = :status", "processedAt = :processedAt"]
    names = {"#status": "status"}
    for index, (key, value) in enumerate(values.items()):
        token = f":v{index}"
        assignments.append(f"#{key} = {token}")
        names[f"#{key}"] = key
        expr_values[token] = value
    orders.update_item(
        Key={"orderId": order_id},
        UpdateExpression="SET " + ", ".join(assignments),
        ExpressionAttributeNames=names,
        ExpressionAttributeValues=expr_values,
    )


def load_order(event: dict, _context: Any) -> dict:
    """Read the uploaded JSON order. Accept direct bucket/key and EventBridge input."""
    bucket, key = event.get("bucket"), event.get("key")
    if not bucket or not key:
        detail = event.get("detail", {})
        bucket = detail.get("bucket", {}).get("name")
        key = detail.get("object", {}).get("key")
    if not bucket or not key:
        raise ValueError("Expected bucket and key in the S3 event")
    response = s3.get_object(Bucket=bucket, Key=unquote(key))
    order = json.loads(response["Body"].read().decode("utf-8"), parse_float=Decimal)
    return {"bucket": bucket, "key": key, "order": order}


def validate_order(event: dict, _context: Any) -> dict:
    order = event.get("order", {})
    if not isinstance(order, dict):
        return {"valid": False, "reason": "Order JSON must contain an object at the top level"}
    problems = []
    if not isinstance(order.get("orderId"), str) or not order["orderId"].strip() or order["orderId"] != order["orderId"].strip():
        problems.append("orderId must be a non-empty string")
    if not isinstance(order.get("customerId"), str) or not order["customerId"].strip() or order["customerId"] != order["customerId"].strip():
        problems.append("customerId must be a non-empty string")
    items = order.get("items")
    if not isinstance(items, list) or not items:
        problems.append("items must be a non-empty array")
    else:
        if len(items) > 50:
            problems.append("orders may contain at most 50 unique product lines")
        seen_product_ids = set()
        for index, item in enumerate(items):
            if not isinstance(item, dict) or not isinstance(item.get("productId"), str) or not item["productId"].strip():
                problems.append(f"items[{index}].productId must be a non-empty string")
                continue
            quantity = item.get("quantity")
            if isinstance(quantity, bool) or not isinstance(quantity, int) or quantity <= 0:
                problems.append(f"items[{index}].quantity must be a positive integer")
            if isinstance(item, dict) and isinstance(item.get("productId"), str):
                if item["productId"] in seen_product_ids:
                    problems.append(f"items[{index}].productId is duplicated; each product must appear once")
                seen_product_ids.add(item["productId"])
    delivery_type = order.get("deliveryType", "STANDARD")
    if not isinstance(delivery_type, str) or delivery_type not in {"STANDARD", "EXPRESS"}:
        problems.append("deliveryType must be STANDARD or EXPRESS")
    payment_method = order.get("paymentMethod")
    if payment_method is not None and (not isinstance(payment_method, str) or not payment_method.strip()):
        problems.append("paymentMethod, when provided, must be a non-empty string")
    if problems:
        return {"valid": False, "reason": "; ".join(problems)}
    return {"valid": True, "reason": "Order structure is valid"}


def claim_order(event: dict, _context: Any) -> dict:
    """Idempotency gate: only the first execution may process a given orderId."""
    order = event["order"]
    order_id = order["orderId"]
    timestamp = _now()
    try:
        orders.put_item(
            Item={
                "orderId": order_id,
                "customerId": order["customerId"],
                "status": "PROCESSING",
                "sourceBucket": event["bucket"],
                "sourceKey": event["key"],
                "createdAt": timestamp,
                "processedAt": timestamp,
                "paymentAttempts": 0,
            },
            ConditionExpression="attribute_not_exists(orderId)",
        )
        return {"duplicate": False, "orderStatus": "PROCESSING"}
    except ClientError as error:
        if error.response["Error"]["Code"] != "ConditionalCheckFailedException":
            raise
        existing = orders.get_item(Key={"orderId": order_id}, ConsistentRead=True).get("Item", {})
        return {"duplicate": True, "orderStatus": existing.get("status", "PROCESSING")}


def check_customer(event: dict, _context: Any) -> dict:
    customer_id = event["order"]["customerId"]
    result = customers.get_item(Key={"customerId": customer_id}, ConsistentRead=True).get("Item")
    return {
        "eligible": bool(result and result.get("eligible") is True),
        "customerId": customer_id,
        "reason": "eligible" if result and result.get("eligible") is True else "Customer missing or blocked",
    }


def check_product(event: dict, _context: Any) -> dict:
    item = event["item"]
    result = products.get_item(Key={"productId": item["productId"]}, ConsistentRead=True).get("Item")
    if not result:
        return {"productId": item["productId"], "available": False, "reason": "Product not found"}
    quantity = int(item["quantity"])
    available = int(result.get("availableQuantity", 0)) >= quantity
    return {
        "productId": item["productId"],
        "name": result.get("name", item["productId"]),
        "quantity": quantity,
        "availableQuantity": int(result.get("availableQuantity", 0)),
        "unitPrice": str(_money(result["unitPrice"])),
        "available": available,
        "reason": "available" if available else "Insufficient product availability",
    }


def evaluate_checks(event: dict, _context: Any) -> dict:
    checks = event.get("checks", {})
    customer = checks.get("customer", {})
    product_checks = checks.get("products", [])
    return {
        "eligible": customer.get("eligible", False),
        "customerReason": customer.get("reason", "Customer check failed"),
        "available": bool(product_checks) and all(p.get("available", False) for p in product_checks),
        "products": product_checks,
        "reason": next((p.get("reason") for p in product_checks if not p.get("available")), "All products available"),
    }


def calculate_total(event: dict, _context: Any) -> dict:
    products_by_id = {item["productId"]: item for item in event["evaluation"]["products"]}
    lines = []
    subtotal = Decimal("0.00")
    for requested in event["order"]["items"]:
        product = products_by_id[requested["productId"]]
        price = _money(product["unitPrice"])
        quantity = int(requested["quantity"])
        line_total = _money(price * quantity)
        subtotal += line_total
        lines.append({
            "productId": requested["productId"], "name": product["name"],
            "quantity": quantity, "unitPrice": str(price), "lineTotal": str(line_total),
        })
    subtotal = _money(subtotal)
    discount = _money(subtotal * Decimal("0.10")) if subtotal > Decimal("500.00") else Decimal("0.00")
    delivery = Decimal("15.00") if event["order"].get("deliveryType", "STANDARD") == "EXPRESS" else Decimal("0.00")
    return {
        "lines": lines, "subtotal": str(subtotal), "discount": str(discount),
        "deliveryCharge": str(delivery), "total": str(_money(subtotal - discount + delivery)),
    }


def save_order_snapshot(event: dict, _context: Any) -> dict:
    order_id = _get_order_id(event)
    pricing = event["pricing"]
    _save_status(
        order_id, "PAYMENT_PENDING", subtotal=Decimal(pricing["subtotal"]),
        discount=Decimal(pricing["discount"]), deliveryCharge=Decimal(pricing["deliveryCharge"]),
        totalAmount=Decimal(pricing["total"]), paymentMethod=event["order"].get("paymentMethod", "SIMULATED"),
    )
    with order_items.batch_writer() as batch:
        for line in pricing["lines"]:
            batch.put_item(Item={"orderId": order_id, **line})
    return {"saved": True, "total": pricing["total"]}


def process_payment(event: dict, _context: Any) -> dict:
    """Simulated payment. paymentScenario can exercise the retry and failure paths."""
    order_id = _get_order_id(event)
    order = orders.get_item(Key={"orderId": order_id}, ConsistentRead=True).get("Item", {})
    attempt = int(order.get("paymentAttempts", 0)) + 1
    orders.update_item(
        Key={"orderId": order_id}, UpdateExpression="SET paymentAttempts = :n",
        ExpressionAttributeValues={":n": attempt},
    )
    scenario = event["order"].get("paymentScenario", "SUCCESS")
    if scenario == "TEMPORARY_FAILURE_ONCE" and attempt == 1:
        raise PaymentTransientError("simulated temporary processor outage")
    if scenario == "PERMANENT_FAILURE":
        raise PaymentPermanentError("simulated card decline")
    return {"paymentId": f"PAY-{order_id}", "status": "SUCCEEDED", "attempt": attempt}


def update_inventory(event: dict, _context: Any) -> dict:
    """Atomically decrement all order products and create per-line idempotency markers."""
    order_id = _get_order_id(event)
    lines = event["pricing"]["lines"]
    if len(lines) * 2 > 100:
        raise ValueError("DynamoDB transaction supports at most 50 order lines in this implementation")
    transact_items = []
    for line in lines:
        product_id, quantity = line["productId"], int(line["quantity"])
        transact_items.extend([
            {"Update": {
                "TableName": products.name, "Key": {"productId": {"S": product_id}},
                "UpdateExpression": "SET availableQuantity = availableQuantity - :q",
                "ConditionExpression": "availableQuantity >= :q",
                "ExpressionAttributeValues": {":q": {"N": str(quantity)}},
            }},
            {"Put": {
                "TableName": inventory_ledger.name,
                "Item": {"orderId": {"S": order_id}, "productId": {"S": product_id}, "quantity": {"N": str(quantity)}, "createdAt": {"S": _now()}},
                "ConditionExpression": "attribute_not_exists(orderId) AND attribute_not_exists(productId)",
            }},
        ])
    try:
        boto3.client("dynamodb").transact_write_items(TransactItems=transact_items)
    except ClientError as error:
        # A repeated invocation after a committed transaction sees all markers and succeeds idempotently.
        existing = [inventory_ledger.get_item(Key={"orderId": order_id, "productId": line["productId"]}, ConsistentRead=True).get("Item") for line in lines]
        if all(existing):
            return {"updated": True, "alreadyApplied": True}
        if error.response["Error"].get("Code") in {
            "TransactionInProgressException", "TransactionConflictException",
            "ProvisionedThroughputExceededException", "ThrottlingException",
            "RequestLimitExceeded", "InternalServerError",
        }:
            raise InventoryTransientError(error.response["Error"].get("Message", "temporary inventory transaction failure")) from error
        raise error
    return {"updated": True, "alreadyApplied": False}


def finalize_order(event: dict, _context: Any) -> dict:
    payment = event.get("payment", {})
    _save_status(_get_order_id(event), "CONFIRMED", paymentId=payment.get("paymentId", ""))
    return {"status": "CONFIRMED", "orderId": _get_order_id(event)}


def reject_order(event: dict, _context: Any) -> dict:
    reason = event.get("rejectionReason")
    if not reason and event.get("validation", {}).get("valid") is False:
        reason = event["validation"].get("reason")
    if not reason and event.get("evaluation", {}).get("eligible") is False:
        reason = event["evaluation"].get("customerReason")
    if not reason and event.get("evaluation", {}).get("available") is False:
        reason = event["evaluation"].get("reason")
    if not reason and event.get("failure"):
        reason = f"Workflow operation failed: {event['failure'].get('Error', 'UnknownError')}"
    reason = reason or "Order rejected"
    _save_status(_get_order_id(event), "REJECTED", rejectionReason=reason)
    return {"status": "REJECTED", "orderId": _get_order_id(event), "reason": reason}


def refund_payment(event: dict, _context: Any) -> dict:
    """Simulated compensation when payment succeeded but inventory could not be committed."""
    payment = event.get("payment", {})
    if payment.get("status") == "SUCCEEDED":
        return {"refunded": True, "refundId": f"REF-{payment.get('paymentId', _get_order_id(event))}"}
    return {"refunded": False, "reason": "No successful payment to compensate"}


def notify_customer(event: dict, _context: Any) -> dict:
    """Notification is simulated and deliberately has no payment or inventory side effect."""
    if event.get("order", {}).get("notificationScenario") == "FAIL":
        raise RuntimeError("Simulated notification provider failure")
    final = event.get("final", {})
    return {"notified": True, "orderId": _get_order_id(event), "status": final.get("status", "REJECTED")}


def generate_report(event: dict, _context: Any) -> dict:
    now = datetime.now(timezone.utc)
    period_hours = int(event.get("periodHours", os.environ.get("REPORT_PERIOD_HOURS", "24")))
    start = now - timedelta(hours=period_hours)
    successful = rejected = 0
    revenue = Decimal("0.00")
    scan_kwargs: dict[str, Any] = {"ProjectionExpression": "#s, totalAmount, processedAt", "ExpressionAttributeNames": {"#s": "status"}}
    while True:
        page = orders.scan(**scan_kwargs)
        for item in page.get("Items", []):
            timestamp = item.get("processedAt", "")
            if timestamp < start.isoformat(timespec="seconds"):
                continue
            if timestamp > now.isoformat(timespec="seconds"):
                continue
            if item.get("status") == "CONFIRMED":
                successful += 1
                revenue += Decimal(str(item.get("totalAmount", "0")))
            elif item.get("status") == "REJECTED":
                rejected += 1
        if "LastEvaluatedKey" not in page:
            break
        scan_kwargs["ExclusiveStartKey"] = page["LastEvaluatedKey"]
    report = {
        "periodStart": start.isoformat(timespec="seconds"),
        "periodEnd": now.isoformat(timespec="seconds"),
        "totalProcessedOrders": successful + rejected,
        "successfulOrders": successful,
        "rejectedOrders": rejected,
        "totalRevenue": str(_money(revenue)),
        "generatedAt": now.isoformat(timespec="seconds"),
    }
    key = f"reports/{now:%Y/%m/%d}/orders-{now:%Y%m%dT%H%M%SZ}.json"
    s3.put_object(Bucket=reports_bucket, Key=key, Body=json.dumps(report, indent=2).encode(), ContentType="application/json")
    return {"reportBucket": reports_bucket, "reportKey": key, "summary": report}
