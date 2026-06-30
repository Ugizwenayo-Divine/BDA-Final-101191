import happybase
from datetime import datetime
import json
import os

connection = happybase.Connection(host="localhost", port=9090, timeout=60000)

table = connection.table("user_sessions")

MAX_LONG = 9223372036854775807


def get_reverse_ts(start_time):
    ts = int(datetime.fromisoformat(start_time).timestamp())
    return MAX_LONG - ts


def build_row_key(session):
    return f"{session['user_id']}#{get_reverse_ts(session['start_time'])}"


def build_hbase_row(session):
    row = {}
    row[b"session_info:session_id"] = session["session_id"].encode()
    row[b"session_info:start_time"] = session["start_time"].encode()
    row[b"session_info:end_time"] = session["end_time"].encode()
    row[b"session_info:duration_seconds"] = str(session["duration_seconds"]).encode()
    row[b"session_info:conversion_status"] = session["conversion_status"].encode()
    row[b"session_info:referrer"] = session["referrer"].encode()

    row[b"device:type"] = session["device_profile"]["type"].encode()
    row[b"device:os"] = session["device_profile"]["os"].encode()
    row[b"device:browser"] = session["device_profile"]["browser"].encode()

    row[b"geo:city"] = session["geo_data"]["city"].encode()
    row[b"geo:state"] = session["geo_data"]["state"].encode()
    row[b"geo:country"] = session["geo_data"]["country"].encode()
    row[b"geo:ip_address"] = session["geo_data"]["ip_address"].encode()

    row[b"activity:viewed_products"] = json.dumps(session["viewed_products"][:50]).encode()
    row[b"activity:page_views"] = json.dumps(session["page_views"][:20]).encode()
    row[b"activity:cart_contents"] = json.dumps(session["cart_contents"]).encode()

    return row


folder = "../data/sessions"

for file in sorted(os.listdir(folder)):
    if file.endswith(".json"):
        print("Processing:", file)

        with open(os.path.join(folder, file)) as f:
            sessions = json.load(f)

        with table.batch(batch_size=200) as batch:
            for session in sessions:
                try:
                    row_key = build_row_key(session)
                    row_data = build_hbase_row(session)

                    batch.put(row_key.encode(), row_data)

                except Exception as e:
                    print("Error:", e)
