import urllib.request
import hashlib
import boto3

s3 = boto3.client("s3")

BUCKET = "quickpulse-datalake"
BASE_URL = "https://raw.githubusercontent.com/NirbhayRane/quickpulse/main/raw_data"

files = ["customers", "products", "orders", "order_items", "delivery_performance",
         "customer_feedback", "inventory", "inventory_monthly", "marketing_performance"]


def lambda_handler(event, context):
    for name in files:
        url = f"{BASE_URL}/{name}.csv"
        data = urllib.request.urlopen(url, timeout=30).read()
        checksum = hashlib.sha256(data).hexdigest()
        key = f"bronze/historical/{name}.csv"
        s3.put_object(Bucket=BUCKET, Key=key, Body=data, Metadata={"sha256": checksum})
        size = s3.head_object(Bucket=BUCKET, Key=key)["ContentLength"]
        if size != len(data):
            raise Exception(f"{name}: size mismatch")
        print(name, len(data), "bytes", checksum[:12])
    return "done"
