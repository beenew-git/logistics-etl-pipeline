"""
Generate sample CSV data for testing the Logistics ETL pipeline.
Uploads to the Bronze layer in S3 with Hive-style partitioning.
"""

import csv
import os
import random
import uuid
from datetime import datetime, timedelta
from io import StringIO

import boto3

# Configuration
NUM_ORDERS = 500
NUM_SHIPMENTS = 450
NUM_INVENTORY = 200
NUM_WAREHOUSES = 10
NUM_MOVEMENTS = 1000
NUM_VEHICLES = 30
NUM_ROUTES = 300
NUM_DRIVERS = 25

CITIES = [
    ("New York", "NY", "US"), ("Los Angeles", "CA", "US"),
    ("Chicago", "IL", "US"), ("Houston", "TX", "US"),
    ("Phoenix", "AZ", "US"), ("Dallas", "TX", "US"),
    ("London", "", "GB"), ("Mumbai", "MH", "IN"),
    ("Toronto", "ON", "CA"), ("Sydney", "NSW", "AU"),
]

CARRIERS = list(range(1, 6))
PRODUCTS = list(range(1001, 1051))


def random_date(start_days_ago=90, end_days_ago=0):
    """Generate a random date within a range."""
    start = datetime.now() - timedelta(days=start_days_ago)
    end = datetime.now() - timedelta(days=end_days_ago)
    delta = end - start
    random_days = random.randint(0, delta.days)
    return start + timedelta(days=random_days)


def generate_orders():
    rows = []
    for i in range(1, NUM_ORDERS + 1):
        dt = random_date()
        city = random.choice(CITIES)
        rows.append({
            "order_id": i,
            "customer_id": random.randint(10001, 10500),
            "order_date": dt.strftime("%Y-%m-%d %H:%M:%S"),
            "order_status": random.choice(["PENDING", "CONFIRMED", "SHIPPED", "DELIVERED", "CANCELLED"]),
            "total_amount": round(random.uniform(10, 5000), 2),
            "currency": random.choice(["USD", "EUR", "GBP", "INR"]),
            "shipping_address": f"{random.randint(1, 999)} {random.choice(['Main', 'Oak', 'Elm', 'Park'])} St, {city[0]}",
            "billing_address": f"{random.randint(1, 999)} {random.choice(['First', 'Second', 'Third'])} Ave, {city[0]}",
            "payment_method": random.choice(["CREDIT_CARD", "DEBIT_CARD", "WIRE", "COD"]),
            "notes": random.choice(["", "Fragile", "Express delivery", "Gift wrap requested", ""]),
        })
    return rows


def generate_shipments():
    rows = []
    for i in range(1, NUM_SHIPMENTS + 1):
        ship_dt = random_date(60, 1)
        est_delivery = ship_dt + timedelta(days=random.randint(1, 14))
        actual = est_delivery + timedelta(days=random.randint(-3, 5)) if random.random() > 0.2 else ""
        status = "DELIVERED" if actual else random.choice(["PENDING", "IN_TRANSIT", "OUT_FOR_DELIVERY"])
        rows.append({
            "shipment_id": i,
            "order_id": random.randint(1, NUM_ORDERS),
            "carrier_id": random.choice(CARRIERS),
            "tracking_number": f"TRK{uuid.uuid4().hex[:10].upper()}",
            "ship_date": ship_dt.strftime("%Y-%m-%d %H:%M:%S"),
            "estimated_delivery": est_delivery.strftime("%Y-%m-%d %H:%M:%S"),
            "actual_delivery": actual.strftime("%Y-%m-%d %H:%M:%S") if actual else "",
            "delivery_status": status,
            "origin_warehouse_id": random.randint(1, NUM_WAREHOUSES),
            "destination_address": f"{random.randint(1, 999)} Delivery Rd",
            "weight_kg": round(random.uniform(0.5, 100), 2),
            "dimensions": f"{random.randint(10, 100)}x{random.randint(10, 100)}x{random.randint(10, 100)}",
            "shipping_cost": round(random.uniform(5, 200), 2),
            "signature_required": random.choice(["Y", "N"]),
        })
    return rows


def generate_inventory():
    rows = []
    inv_id = 1
    for wh_id in range(1, NUM_WAREHOUSES + 1):
        for prod_id in random.sample(PRODUCTS, min(20, len(PRODUCTS))):
            on_hand = random.randint(0, 500)
            reserved = random.randint(0, min(on_hand, 100))
            rows.append({
                "inventory_id": inv_id,
                "product_id": prod_id,
                "warehouse_id": wh_id,
                "quantity_on_hand": on_hand,
                "quantity_reserved": reserved,
                "quantity_available": on_hand - reserved,
                "reorder_point": random.randint(10, 50),
                "reorder_quantity": random.randint(50, 200),
                "unit_cost": round(random.uniform(5, 500), 2),
                "last_counted_date": random_date(30, 0).strftime("%Y-%m-%d"),
            })
            inv_id += 1
    return rows


def generate_warehouses():
    rows = []
    for i in range(1, NUM_WAREHOUSES + 1):
        city = CITIES[i % len(CITIES)]
        rows.append({
            "warehouse_id": i,
            "warehouse_name": f"Warehouse {city[0]} #{i}",
            "address": f"{random.randint(1, 999)} Industrial Blvd",
            "city": city[0],
            "state": city[1],
            "country": city[2],
            "postal_code": f"{random.randint(10000, 99999)}",
            "capacity_sqft": random.randint(10000, 200000),
            "warehouse_type": random.choice(["DISTRIBUTION_CENTER", "FULFILLMENT", "COLD_STORAGE", "CROSS_DOCK"]),
            "manager_name": f"Manager {i}",
            "phone": f"+1-555-{random.randint(100, 999)}-{random.randint(1000, 9999)}",
            "is_active": random.choice(["Y", "Y", "Y", "N"]),
        })
    return rows


def generate_inventory_movements():
    rows = []
    for i in range(1, NUM_MOVEMENTS + 1):
        rows.append({
            "movement_id": i,
            "product_id": random.choice(PRODUCTS),
            "warehouse_id": random.randint(1, NUM_WAREHOUSES),
            "movement_type": random.choice(["INBOUND", "OUTBOUND", "OUTBOUND", "TRANSFER", "ADJUSTMENT"]),
            "quantity": random.randint(1, 100),
            "reference_id": f"REF-{random.randint(1000, 9999)}",
            "movement_date": random_date(30, 0).strftime("%Y-%m-%d %H:%M:%S"),
            "performed_by": f"Operator {random.randint(1, 20)}",
            "notes": random.choice(["", "Routine", "Emergency restock", "Return", ""]),
        })
    return rows


def generate_vehicles():
    rows = []
    for i in range(1, NUM_VEHICLES + 1):
        last_maint = random_date(90, 10)
        rows.append({
            "vehicle_id": i,
            "vehicle_type": random.choice(["TRUCK", "VAN", "SEMI"]),
            "license_plate": f"{random.choice('ABCDEFGH')}{random.choice('ABCDEFGH')}{random.randint(100, 999)}",
            "make": random.choice(["Ford", "Volvo", "Mercedes", "Freightliner", "Toyota"]),
            "model": random.choice(["Transit", "FH16", "Sprinter", "Cascadia", "Hino"]),
            "year": random.randint(2018, 2025),
            "capacity_kg": round(random.uniform(500, 20000), 2),
            "fuel_type": random.choice(["DIESEL", "GASOLINE", "ELECTRIC"]),
            "current_status": random.choice(["ACTIVE", "ACTIVE", "ACTIVE", "MAINTENANCE", "IDLE"]),
            "last_maintenance": last_maint.strftime("%Y-%m-%d"),
            "next_maintenance": (last_maint + timedelta(days=random.randint(30, 90))).strftime("%Y-%m-%d"),
            "assigned_driver_id": random.randint(1, NUM_DRIVERS) if random.random() > 0.1 else "",
            "gps_tracker_id": f"GPS-{uuid.uuid4().hex[:8].upper()}",
        })
    return rows


def generate_routes():
    rows = []
    for i in range(1, NUM_ROUTES + 1):
        planned_dep = random_date(30, 0)
        planned_arr = planned_dep + timedelta(hours=random.randint(1, 48))
        actual_dep = planned_dep + timedelta(minutes=random.randint(-30, 60)) if random.random() > 0.1 else ""
        actual_arr = planned_arr + timedelta(minutes=random.randint(-60, 120)) if actual_dep and random.random() > 0.2 else ""
        dist = round(random.uniform(10, 2000), 2)
        rows.append({
            "route_id": i,
            "vehicle_id": random.randint(1, NUM_VEHICLES),
            "driver_id": random.randint(1, NUM_DRIVERS),
            "origin_location": random.choice(CITIES)[0],
            "destination_location": random.choice(CITIES)[0],
            "planned_departure": planned_dep.strftime("%Y-%m-%d %H:%M:%S"),
            "actual_departure": actual_dep.strftime("%Y-%m-%d %H:%M:%S") if actual_dep else "",
            "planned_arrival": planned_arr.strftime("%Y-%m-%d %H:%M:%S"),
            "actual_arrival": actual_arr.strftime("%Y-%m-%d %H:%M:%S") if actual_arr else "",
            "distance_km": dist,
            "fuel_consumed": round(dist / random.uniform(3, 8), 2) if actual_arr else "",
            "route_status": "COMPLETED" if actual_arr else random.choice(["PLANNED", "IN_PROGRESS"]),
            "num_stops": random.randint(0, 10),
        })
    return rows


def generate_drivers():
    first_names = ["John", "Jane", "Bob", "Alice", "Carlos", "Maria", "Wei", "Priya", "James", "Sarah"]
    last_names = ["Smith", "Johnson", "Williams", "Brown", "Garcia", "Miller", "Davis", "Chen", "Patel", "Wilson"]
    rows = []
    for i in range(1, NUM_DRIVERS + 1):
        fname = random.choice(first_names)
        lname = random.choice(last_names)
        rows.append({
            "driver_id": i,
            "driver_name": f"{fname} {lname}",
            "license_number": f"DL{random.randint(100000, 999999)}",
            "license_expiry": random_date(-365, 730).strftime("%Y-%m-%d"),
            "phone": f"+1-555-{random.randint(100, 999)}-{random.randint(1000, 9999)}",
            "email": f"{fname.lower()}.{lname.lower()}@logistics.com",
            "hire_date": random_date(1825, 30).strftime("%Y-%m-%d"),
            "employment_status": random.choice(["ACTIVE", "ACTIVE", "ACTIVE", "ON_LEAVE"]),
            "certifications": random.choice(["CDL-A", "CDL-B", "CDL-A,HAZMAT", "CDL-B,TANKER", ""]),
        })
    return rows


def rows_to_csv(rows):
    """Convert list of dicts to CSV string."""
    if not rows:
        return ""
    output = StringIO()
    writer = csv.DictWriter(output, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()


def save_locally(entity, rows, base_dir):
    """Save CSV to local directory for inspection."""
    os.makedirs(base_dir, exist_ok=True)
    filepath = os.path.join(base_dir, f"{entity}.csv")
    csv_content = rows_to_csv(rows)
    with open(filepath, "w", newline="") as f:
        f.write(csv_content)
    print(f"  Saved {len(rows)} rows to {filepath}")


def upload_to_s3(entity, rows, bucket, region):
    """Upload CSV to S3 bronze layer with Hive partitioning."""
    s3_client = boto3.client("s3", region_name=region)
    now = datetime.now()
    key = f"bronze/{entity}/year={now.year}/month={now.month:02d}/day={now.day:02d}/{entity}_{now.strftime('%Y%m%d_%H%M%S')}.csv"

    csv_content = rows_to_csv(rows)
    s3_client.put_object(
        Bucket=bucket,
        Key=key,
        Body=csv_content.encode("utf-8"),
        ContentType="text/csv"
    )
    print(f"  Uploaded {len(rows)} rows to s3://{bucket}/{key}")


def main():
    import argparse

    parser = argparse.ArgumentParser(description="Generate sample logistics data")
    parser.add_argument("--local-only", action="store_true", help="Save locally without uploading to S3")
    parser.add_argument("--bucket", help="S3 bucket name for upload")
    parser.add_argument("--region", default="us-east-1", help="AWS region")
    parser.add_argument("--output-dir", default="./sample_data", help="Local output directory")
    args = parser.parse_args()

    generators = {
        "orders": generate_orders,
        "shipments": generate_shipments,
        "inventory": generate_inventory,
        "warehouses": generate_warehouses,
        "inventory_movements": generate_inventory_movements,
        "vehicles": generate_vehicles,
        "routes": generate_routes,
        "drivers": generate_drivers,
    }

    print("Generating sample logistics data...")
    for entity, gen_func in generators.items():
        rows = gen_func()
        save_locally(entity, rows, args.output_dir)

        if not args.local_only and args.bucket:
            upload_to_s3(entity, rows, args.bucket, args.region)

    print(f"\nDone! Generated data for {len(generators)} entities.")

    if args.local_only or not args.bucket:
        print(f"Files saved to: {args.output_dir}/")
        print("\nTo upload to S3, run:")
        print(f"  python {__file__} --bucket YOUR_DATALAKE_BUCKET --region {args.region}")


if __name__ == "__main__":
    main()
