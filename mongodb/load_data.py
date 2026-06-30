from pymongo import MongoClient
import json
import os

# 1. Connect to MongoDB
client = MongoClient("mongodb://localhost:27017")
db = client["ecommerce"]


# Function to load JSON
def load_json(file_path):
    with open(file_path, "r") as f:
        return json.load(f)


# Insert data function
def insert_data(collection_name, data):
    collection = db[collection_name]

    # Delete old data
    collection.delete_many({})

    if isinstance(data, list):
        collection.insert_many(data)
    else:
        collection.insert_one(data)

    print(f"Inserted into {collection_name}: {len(data) if isinstance(data, list) else 1}")


# Load all datasets
BASE_PATH = "../data"

users = load_json(os.path.join(BASE_PATH, "users.json"))
products = load_json(os.path.join(BASE_PATH, "products.json"))
categories = load_json(os.path.join(BASE_PATH, "categories.json"))
transactions = load_json(os.path.join(BASE_PATH, "transactions.json"))

insert_data("users", users)
insert_data("products", products)
insert_data("categories", categories)
insert_data("transactions", transactions)

print("All data loaded successfully")
