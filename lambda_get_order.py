import json
import boto3
from decimal import Decimal

dynamodb = boto3.resource("dynamodb", region_name="ap-south-1")
table = dynamodb.Table("Orders")

def lambda_handler(event, context):
    order_id = int(event["pathParameters"]["order_id"])
    response = table.get_item(Key={"Order_id": order_id})
    item = response.get("Item")
    if not item:
        return {"statusCode": 404, "body": json.dumps({"message": "Order not found"})}
    # Decimal cannot go into JSON directly, convert it
    for key, value in item.items():
        if isinstance(value, Decimal):
            item[key] = float(value)
    return {"statusCode": 200, "body": json.dumps(item)}