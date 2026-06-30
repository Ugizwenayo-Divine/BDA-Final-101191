import json
import os
from collections import defaultdict
from datetime import datetime
import happybase

connection = happybase.Connection(host="localhost", port=9090)
table = connection.table("product_metrics")

metrics = defaultdict(lambda: {"views": 0, "add_to_cart": 0, "purchases": 0})


def get_date(ts):
    return datetime.fromisoformat(ts).date().isoformat()


sessions_folder = "../data/sessions"
transactions_file = "../data/transactions.json"

for file in sorted(os.listdir(sessions_folder)):
    if file.endswith(".json"):
        with open(os.path.join(sessions_folder, file)) as f:
            sessions = json.load(f)

        for session in sessions:
            date = get_date(session["start_time"])

            for product_id in session.get("viewed_products", []):
                key = f"{product_id}#{date}"
                metrics[key]["views"] += 1

            for product_id in session.get("cart_contents", {}).keys():
                key = f"{product_id}#{date}"
                metrics[key]["add_to_cart"] += 1

with open(transactions_file) as f:
    transactions = json.load(f)
for txn in transactions:
    date = get_date(txn["timestamp"])

    for item in txn.get("items", []):
        product_id = item["product_id"]
        quantity = item["quantity"]

        key = f"{product_id}#{date}"
        metrics[key]["purchases"] += quantity

with table.batch(batch_size=200) as batch:
    for key, value in metrics.items():
        batch.put(
            key.encode(),
            {
                b"metrics:views": str(value["views"]).encode(),
                b"metrics:add_to_cart": str(value["add_to_cart"]).encode(),
                b"metrics:purchases": str(value["purchases"]).encode(),
            },
        )

print("Done")
