"""Load the small demonstration customer and product dataset into DynamoDB."""

import argparse
import json
from pathlib import Path

import boto3
from decimal import Decimal


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--stack-name", default="order-workflows", help="SAM stack name")
    parser.add_argument("--region", help="AWS region; defaults to the AWS CLI configured region")
    args = parser.parse_args()
    session = boto3.Session(region_name=args.region)
    resource = session.resource("dynamodb")
    prefix = args.stack_name
    data = json.loads(Path(__file__).with_name("seed-data.json").read_text(encoding="utf-8"), parse_float=Decimal)
    for customer in data["customers"]:
        resource.Table(f"{prefix}-Customers").put_item(Item=customer)
    for product in data["products"]:
        product["unitPrice"] = Decimal(product["unitPrice"])
        resource.Table(f"{prefix}-Products").put_item(Item=product)
    print(f"Seeded {len(data['customers'])} customers and {len(data['products'])} products for {prefix}.")


if __name__ == "__main__":
    main()
