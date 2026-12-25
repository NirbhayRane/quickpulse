import argparse
import csv
import random
import time
from collections import Counter
from datetime import date, datetime, timedelta
from pathlib import Path

import mysql.connector
from faker import Faker

SLOW_CITY = "Pune"
QUIET_CITY = "Hyderabad"
SHORT_CITY, SHORT_PRODUCT = "Bangalore", 100049
FLAW_RATE = 0.01
NEW_CUSTOMER_RATE = 0.05
NEW_PRODUCT_RATE, NEW_PRODUCT_LIMIT = 0.02, 12
FEEDBACK_RATE = 0.3
PARTNER_CHANGE_RATE = 0.03
DAMAGE_RATE = 0.05
MARKETING_EVERY = 20

args = argparse.ArgumentParser()
args.add_argument("data", type=Path, help="folder with the clean historical CSVs")
args.add_argument("--every", type=float, default=5, help="seconds between new orders")
args.add_argument("--problems", action="store_true", help="switch on the built-in problems")
args = args.parse_args()


def read(name):
    with open(args.data / f"{name}.csv", newline="") as f:
        return list(csv.DictReader(f))


def when(text):
    return datetime.strptime(text, "%Y-%m-%d %H:%M:%S")


# Patterns taken from history: each new order copies the timing and payment of a real past order
history = [{
    "payment": o["payment_method"],
    "status": o["delivery_status"],
    "promised": when(o["promised_delivery_time"]) - when(o["order_date"]),
} for o in read("orders")]
deliveries = read("delivery_performance")
late = [d for d in deliveries if d["delivery_status"] != "On Time"]
late_orders = {d["order_id"] for d in late}
reviews = read("customer_feedback")
reviews_late = [r for r in reviews if r["order_id"] in late_orders]
reviews_on_time = [r for r in reviews if r["order_id"] not in late_orders]
campaigns = read("marketing_performance")
fake = Faker("en_IN")
waited = set()
placed = 0
items = read("order_items")
item_counts = list(Counter(i["order_id"] for i in items).values())
quantities = [int(i["quantity"]) for i in items]

env_file = Path(__file__).parent.parent / "docker" / ".env"
env = dict(line.split("=", 1) for line in env_file.read_text().splitlines() if "=" in line)
db = mysql.connector.connect(
    host="127.0.0.1", port=3306, user="quickpulse",
    password=env["MYSQL_PASSWORD"], database="quickpulse",
)
cursor = db.cursor()


def query(sql, values=()):
    cursor.execute(sql, values)
    return cursor.fetchall()


city_of_store = dict(query("SELECT store_id, city FROM stores"))
customers = [(cid, address.split(",")[-1].split("-")[0].strip())
             for cid, address in query("SELECT customer_id, address FROM customers")]
prices = dict(query("SELECT product_id, price FROM products"))
areas = [tuple(row) for row in query(
    "SELECT area, pincode, TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(address, ',', -1), '-', 1)), "
    "TRIM(SUBSTRING_INDEX(SUBSTRING_INDEX(address, ',', 3), ',', -1)) FROM customers")]


def add_customer():
    customer_id = query("SELECT MAX(customer_id) FROM customers")[0][0] + 1
    area, pincode, city, road = random.choice(areas)
    name = fake.name()
    email = f"{name.lower().replace(' ', '.').replace('..', '.')}{customer_id % 10000}@example.com"
    cursor.execute(
        "INSERT INTO customers (customer_id, customer_name, email, phone, address, area, pincode, "
        "registration_date, customer_segment, total_orders, avg_order_value) "
        "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'New', 0, 0)",
        (customer_id, name, email, "+91" + str(random.randint(6000000000, 9999999999)),
         f"{random.randint(1, 99)}, {fake.last_name()} Residency, {road}, {area}, {city}-{pincode}",
         area, pincode, date.today()))
    db.commit()
    customers.append((customer_id, city))
    print(f"new customer {customer_id} {name}, {city}")
    return customer_id, city


def add_product():
    rows = query("SELECT product_id, product_name, category, brand, price, mrp, margin_percentage, "
                 "shelf_life_days, min_stock_level, max_stock_level FROM products")
    newest = max(row[0] for row in rows)
    if newest - 100270 >= NEW_PRODUCT_LIMIT:
        return
    base = random.choice([row for row in rows if row[0] <= 100270])
    brand = random.choice(sorted({row[3] for row in rows if row[2] == base[2] and row[3] != base[3]} or {base[3]}))
    name = base[1].replace(base[3], brand, 1)
    if name in {row[1] for row in rows}:
        return
    price = round(float(base[4]) * random.uniform(0.9, 1.1))
    mrp = round(price * float(base[5]) / float(base[4]))
    cursor.execute("INSERT INTO products VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                   (newest + 1, name, base[2], brand, price, mrp, base[6], base[7], base[8], base[9]))
    for store in city_of_store:
        cursor.execute("INSERT INTO stock VALUES (%s, %s, %s)",
                       (store, newest + 1, max(30, random.randint(base[8], base[9]))))
    db.commit()
    prices[newest + 1] = query("SELECT price FROM products WHERE product_id = %s", (newest + 1,))[0][0]
    print(f"new product {newest + 1} {name}")


def add_inventory(product, received=0, damaged=0):
    cursor.execute(
        "INSERT INTO inventory (product_id, date, stock_received, damaged_stock) VALUES (%s, %s, %s, %s) "
        "ON DUPLICATE KEY UPDATE stock_received = stock_received + %s, damaged_stock = damaged_stock + %s",
        (product, date.today(), received, damaged, received, damaged))


def add_marketing():
    past = random.choice(campaigns)
    scale = random.uniform(0.8, 1.2)
    impressions = round(int(past["impressions"]) * scale)
    spend = round(float(past["spend"]) * scale, 2)
    revenue = round(float(past["revenue_generated"]) * random.uniform(0.8, 1.2), 2)
    cursor.execute(
        "INSERT INTO marketing_performance (campaign_name, date, target_audience, channel, impressions, "
        "clicks, conversions, spend, revenue_generated, roas) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
        (past["campaign_name"], date.today(), past["target_audience"], past["channel"], impressions,
         min(impressions, round(int(past["clicks"]) * scale)), round(int(past["conversions"]) * scale),
         spend, revenue, round(revenue / spend, 2)))
    db.commit()


def change_partners():
    change = random.choices(["off", "back", "left", "joined"], weights=[4, 4, 1, 1])[0]
    if change == "joined":
        newest = query("SELECT MAX(delivery_partner_id) FROM delivery_partners")[0][0]
        cursor.execute("INSERT INTO delivery_partners (delivery_partner_id, store_id) VALUES (%s, %s)",
                       (newest + 1, random.choice(list(city_of_store))))
    else:
        before, after = {"off": ("Active", "Off duty"), "back": ("Off duty", "Active"),
                         "left": ("Active", "Left")}[change]
        cursor.execute("UPDATE delivery_partners SET partner_status = %s WHERE partner_status = %s "
                       "ORDER BY RAND() LIMIT 1", (after, before))
    db.commit()


def place_order():
    global placed
    if random.random() < NEW_PRODUCT_RATE:
        add_product()
    if random.random() < PARTNER_CHANGE_RATE:
        change_partners()
    customer, city = add_customer() if random.random() < NEW_CUSTOMER_RATE else random.choice(customers)
    if args.problems and city == QUIET_CITY and random.random() < 0.6:
        return
    store = random.choice([s for s, c in city_of_store.items() if c == city])
    past = random.choice(history)

    stock = dict(query("SELECT product_id, quantity FROM stock WHERE store_id = %s FOR UPDATE", (store,)))
    wanted = {p: random.choice(quantities) for p in random.sample(list(prices), random.choice(item_counts))}
    short = args.problems and city == SHORT_CITY
    if short:
        wanted[SHORT_PRODUCT] = 3
    basket = {p: q for p, q in wanted.items() if stock[p] >= q}
    if not basket:
        db.rollback()
        return

    now = datetime.now().replace(microsecond=0)
    total = sum(prices[p] * q for p, q in basket.items())
    cursor.execute(
        "INSERT INTO orders (customer_id, order_date, promised_delivery_time, order_total, "
        "payment_method, store_id) VALUES (%s, %s, %s, %s, %s, %s)",
        (customer, now, now + past["promised"], total, past["payment"], store))
    order_id = cursor.lastrowid

    # About 1% of orders carry one mistake, as an app might send it; the order total stays correct
    flawed = random.choice(list(basket)) if random.random() < FLAW_RATE else None
    flaw = random.choice(["quantity", "price"])
    for product, quantity in basket.items():
        bad = product == flawed
        cursor.execute(
            "INSERT INTO order_items (order_id, product_id, quantity, unit_price) VALUES (%s, %s, %s, %s)",
            (order_id, product,
             -quantity if bad and flaw == "quantity" else quantity,
             None if bad and flaw == "price" else prices[product]))

        left = stock[product] - quantity
        if left < 20 and not (short and product == SHORT_PRODUCT):
            left += 100
            add_inventory(product, received=100)
        if random.random() < DAMAGE_RATE and left > 0:
            left -= 1
            add_inventory(product, damaged=1)
        cursor.execute("UPDATE stock SET quantity = %s WHERE store_id = %s AND product_id = %s",
                       (left, store, product))
    db.commit()
    placed += 1
    if placed % MARKETING_EVERY == 1:
        add_marketing()
    print(f"order {order_id} placed, {city} store {store}, {len(basket)} items, {total}")


def move_orders(due):
    open_orders = query("SELECT order_id, order_status, store_id, delivery_partner_id, "
                        "promised_delivery_time FROM orders WHERE order_status <> 'Delivered' ORDER BY order_id")
    for order_id, status, store, partner, promised in open_orders:
        if time.time() < due.setdefault(order_id, time.time() + random.uniform(5, 15)):
            continue
        if status == "Placed":
            cursor.execute("UPDATE orders SET order_status = 'Packed' WHERE order_id = %s", (order_id,))
        elif status == "Packed":
            free = query("SELECT delivery_partner_id FROM delivery_partners "
                         "WHERE store_id = %s AND partner_status = 'Active' FOR UPDATE", (store,))
            if not free:
                waited.add(order_id)
                continue
            partner = random.choice(free)[0]
            cursor.execute("UPDATE delivery_partners SET partner_status = 'On delivery' "
                           "WHERE delivery_partner_id = %s", (partner,))
            cursor.execute("UPDATE orders SET order_status = 'Out for delivery', delivery_partner_id = %s "
                           "WHERE order_id = %s", (partner, order_id))
        else:
            slow = args.problems and city_of_store[store] == SLOW_CITY and random.random() < 0.6
            past = random.choice(late if slow else deliveries)
            minutes = int(past["delivery_time_minutes"])
            reason = past["reasons_if_delayed"] or None
            if order_id in waited and reason:
                reason = "Partner unavailable"
            # The clock is compressed: the recorded time follows history, not the seconds waited
            actual = promised + timedelta(minutes=minutes)
            cursor.execute("UPDATE orders SET order_status = 'Delivered', actual_delivery_time = %s, "
                           "delivery_status = %s WHERE order_id = %s", (actual, past["delivery_status"], order_id))
            cursor.execute("INSERT INTO delivery_performance VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                           (order_id, partner, promised, actual, minutes, past["distance_km"],
                            past["delivery_status"], reason))
            cursor.execute("UPDATE delivery_partners SET partner_status = 'Active' "
                           "WHERE delivery_partner_id = %s", (partner,))
            if random.random() < FEEDBACK_RATE:
                review = random.choice(reviews_on_time if past["delivery_status"] == "On Time" else reviews_late)
                cursor.execute(
                    "INSERT INTO customer_feedback (order_id, customer_id, rating, feedback_text, "
                    "feedback_category, sentiment, feedback_date) "
                    "SELECT order_id, customer_id, %s, %s, %s, %s, %s FROM orders WHERE order_id = %s",
                    (review["rating"], review["feedback_text"], review["feedback_category"],
                     review["sentiment"], date.today(), order_id))
        due[order_id] = time.time() + random.uniform(5, 15)
        db.commit()
    db.commit()


due = {}
next_order = time.time()
print(f"one order every {args.every} s, problems {'on' if args.problems else 'off'}; Ctrl+C to stop")
try:
    while True:
        if time.time() >= next_order:
            place_order()
            next_order = time.time() + args.every
        move_orders(due)
        time.sleep(0.5)
except KeyboardInterrupt:
    db.rollback()
    print("stopped; unfinished orders continue on the next run")
db.close()
