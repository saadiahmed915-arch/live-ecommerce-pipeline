import json
import boto3
from decimal import Decimal

dynamodb = boto3.resource("dynamodb", region_name="ap-south-1")
table = dynamodb.Table("Orders")

count = 0
with open("batch_0001.json", "r") as f:
    for line in f:
        if count >= 1000:
            break
        order = json.loads(line)
        order["Order_id"] = order.pop("order_id")
        # DynamoDB does not accept float, convert amount to Decimal
        order["amount"] = Decimal(str(order["amount"]))
        table.put_item(Item=order)
        count += 1

print(f"Loaded {count} orders into DynamoDB table 'Orders'.")