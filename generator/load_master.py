import csv
import sys
from pathlib import Path

import mysql.connector

data = Path(sys.argv[1])
env_file = Path(__file__).parent.parent / "docker" / ".env"
env = dict(line.split("=", 1) for line in env_file.read_text().splitlines() if "=" in line)


def read(name):
    with open(data / f"{name}.csv", newline="") as f:
        return [{k: v if v != "" else None for k, v in row.items()} for row in csv.DictReader(f)]


customers = read("customers")
products = read("products")
orders = read("orders")

# Each store serves one city, taken from the addresses of its customers
city_of = {c["customer_id"]: c["address"].split(",")[-1].split("-")[0].strip() for c in customers}
stores = sorted({(o["store_id"], city_of[o["customer_id"]]) for o in orders})
partners = sorted({(o["delivery_partner_id"], o["store_id"]) for o in orders})

assert len(stores) == len({s for s, _ in stores}), "a store has more than one city"
assert len(partners) == len({p for p, _ in partners}), "a partner has more than one store"

db = mysql.connector.connect(
    host="127.0.0.1", port=3306, user="quickpulse",
    password=env["MYSQL_PASSWORD"], database="quickpulse",
)
cursor = db.cursor()


def load(table, columns, rows):
    # Rows already in the table are left as they are, so the script can be run again
    sql = (f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({', '.join(['%s'] * len(columns))}) "
           f"ON DUPLICATE KEY UPDATE {columns[0]} = {columns[0]}")
    cursor.executemany(sql, rows)
    cursor.execute(f"SELECT COUNT(*) FROM {table}")
    print(f"{table}: {len(rows)} read, {cursor.fetchone()[0]} in MySQL")


load("stores", ["store_id", "city"], stores)
load("customers", list(customers[0]), [tuple(r.values()) for r in customers])
load("products", list(products[0]), [tuple(r.values()) for r in products])
load("delivery_partners", ["delivery_partner_id", "store_id"], partners)

db.commit()
db.close()
