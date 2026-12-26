"""Populate only the isolated synthetic DEMO database; never wipe real collections."""
from __future__ import annotations
import os
from pymongo import MongoClient
from demo.fixtures import make_sample


def main():
    database = os.getenv("MONGO_DATABASE", "aeroguard_demo")
    if database != "aeroguard_demo":
        raise RuntimeError("Refus de modifier une base autre que aeroguard_demo")
    uri = os.getenv("MONGO_URI", "mongodb://mongodb:27017")
    data = make_sample()
    with MongoClient(uri, serverSelectionTimeoutMS=10000) as client:
        client.admin.command("ping")
        db = client[database]
        for collection, rows in data.items():
            db[collection].delete_many({"mode": "demo"})
            if rows:
                db[collection].insert_many(rows, ordered=False)
            print(f"DEMO SYNTHETIQUE | {collection}: {len(rows)} lignes", flush=True)


if __name__ == "__main__":
    main()
