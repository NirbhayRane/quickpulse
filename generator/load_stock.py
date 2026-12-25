import random
from pathlib import Path

import mysql.connector

env_file = Path(__file__).parent.parent / "docker" / ".env"
env = dict(line.split("=", 1) for line in env_file.read_text().splitlines() if "=" in line)

db = mysql.connector.connect(
    host="127.0.0.1", port=3306, user="quickpulse",
    password=env["MYSQL_PASSWORD"], database="quickpulse",
)
cursor = db.cursor()

# Starting quantities are made up: a number between each product's minimum and maximum stock level
cursor.execute("SELECT store_id FROM stores ORDER BY store_id")
stores = [row[0] for row in cursor.fetchall()]
cursor.execute("SELECT product_id, min_stock_level, max_stock_level FROM products ORDER BY product_id")
products = cursor.fetchall()

random.seed(42)
rows = [(store, product, random.randint(low, high)) for store in stores for product, low, high in products]
# Anything below the restock level of 20 starts at 30, so no warning is raised before the first order
rows = [(store, product, quantity if quantity >= 20 else 30) for store, product, quantity in rows]

# Stock already in the table is left as it is, so a rerun does not reset it
cursor.executemany(
    "INSERT INTO stock (store_id, product_id, quantity) VALUES (%s, %s, %s) "
    "ON DUPLICATE KEY UPDATE quantity = quantity", rows)
db.commit()

cursor.execute("SELECT COUNT(*), MIN(quantity), MAX(quantity), SUM(quantity) FROM stock")
count, low, high, total = cursor.fetchone()
print(f"stock: {count} rows, quantity {low} to {high}, {total} units")
db.close()
