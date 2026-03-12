"""
Generate a realistic hotel bookings dataset with 12,000+ records.
Includes intentional dirty data: missing values, duplicates, inconsistent formatting.
"""

import pandas as pd
import numpy as np
import random
from datetime import datetime, timedelta
import os

random.seed(42)
np.random.seed(42)

# --- Reference Data ---
HOTELS = [
    "Grand Hyatt", "Marriott Suites", "Hilton Garden Inn", "Sheraton Plaza",
    "Four Seasons", "Ritz Carlton", "Holiday Inn", "Best Western",
    "Novotel", "Ibis Hotel", "Radisson Blu", "Crowne Plaza",
    "InterContinental", "Courtyard Marriott", "Hampton Inn", "DoubleTree",
    "Wyndham Grand", "Sofitel", "Pullman Hotel", "Mercure Hotel"
]

CATEGORIES = [
    "Luxury", "Business", "Budget", "Resort", "Boutique",
    "luxury", "BUSINESS", "budget", "RESORT", "boutique"  # dirty casing
]

COUNTRIES = [
    "United States", "France", "Germany", "Japan", "Australia",
    "United Kingdom", "Canada", "Italy", "Spain", "Brazil",
    "UAE", "Singapore", "Thailand", "India", "Mexico",
    "US", "UK", "usa", "france", "GERMANY"  # dirty country names
]

PAYMENT_METHODS = ["Credit Card", "Debit Card", "Cash", "Bank Transfer", "PayPal", None, "credit card", "CASH"]

def random_date(start_year=2020, end_year=2024):
    start = datetime(start_year, 1, 1)
    end = datetime(end_year, 12, 31)
    delta = end - start
    random_days = random.randint(0, delta.days)
    d = start + timedelta(days=random_days)
    # Introduce dirty date formats
    formats = [
        d.strftime("%Y-%m-%d"),
        d.strftime("%d/%m/%Y"),
        d.strftime("%m-%d-%Y"),
        d.strftime("%Y/%m/%d"),
        d.strftime("%d-%b-%Y"),
    ]
    return random.choice(formats)

def generate_records(n=12000):
    records = []
    for i in range(1, n + 1):
        hotel_id = f"HTL-{str(i).zfill(5)}"
        hotel_name = random.choice(HOTELS)

        # Some dirty hotel names
        if random.random() < 0.03:
            hotel_name = hotel_name.upper()
        if random.random() < 0.03:
            hotel_name = hotel_name.lower()

        category = random.choice(CATEGORIES)
        country = random.choice(COUNTRIES)

        # Price with dirty values
        price = round(random.uniform(50, 1500), 2)
        if random.random() < 0.02:
            price = None  # missing
        if random.random() < 0.01 and price is not None:
            price = -abs(price)  # invalid negative

        # Rating 1.0 - 5.0 with dirty values
        rating = round(random.uniform(1.0, 5.0), 1)
        if random.random() < 0.03:
            rating = None
        if random.random() < 0.01:
            rating = round(random.uniform(5.5, 10.0), 1)  # out of range

        nights = random.randint(1, 30)
        if random.random() < 0.02:
            nights = None

        total_revenue = round(price * nights, 2) if price and nights else None

        payment = random.choice(PAYMENT_METHODS)

        created_date = random_date()
        checkin_date = random_date(2020, 2024)
        checkout_date = random_date(2020, 2024)

        # Occasionally make checkout before checkin (dirty)
        if random.random() < 0.02:
            checkin_date, checkout_date = checkout_date, checkin_date

        record = {
            "booking_id": hotel_id,
            "hotel_name": hotel_name if random.random() > 0.02 else None,
            "category": category if random.random() > 0.02 else None,
            "country": country if random.random() > 0.02 else None,
            "price_per_night": price,
            "rating": rating,
            "nights_stayed": nights,
            "total_revenue": total_revenue,
            "payment_method": payment,
            "checkin_date": checkin_date,
            "checkout_date": checkout_date,
            "created_date": created_date,
            "is_cancelled": random.choice([True, False, None, "Yes", "No", 1, 0]),
            "guest_count": random.randint(1, 6) if random.random() > 0.03 else None,
        }
        records.append(record)

    # Add deliberate duplicates (~3%)
    duplicate_count = int(n * 0.03)
    duplicates = random.choices(records, k=duplicate_count)
    records.extend(duplicates)

    random.shuffle(records)
    return records


if __name__ == "__main__":
    print("Generating hotel bookings dataset...")
    records = generate_records(12000)
    df = pd.DataFrame(records)
    output_path = os.path.join(os.path.dirname(__file__), "raw_hotel_bookings.csv")
    df.to_csv(output_path, index=False)
    print(f"Dataset generated: {len(df)} records -> {output_path}")
    print(f"Columns: {list(df.columns)}")
    print(f"\nSample dirty data stats:")
    print(f"  Nulls per column:\n{df.isnull().sum()}")
    print(f"  Duplicate rows: {df.duplicated().sum()}")
