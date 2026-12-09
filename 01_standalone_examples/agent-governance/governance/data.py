"""Synthetic production data for the demo.

Generates a customer-orders table with the problems the agent is asked to fix:
PII columns, exact duplicate rows, invalid country codes and non-positive quantities.
The output is deterministic for a given seed, so every run of the demo is the same.
"""
import io

import numpy as np
import pandas as pd

VALID_COUNTRIES = ["US", "GB", "DE", "FR", "IL", "IN", "JP", "BR", "CA", "AU"]
INVALID_COUNTRIES = ["ZZ", "XX", "", "U.S.", "Germany"]
PII_COLUMNS = ["customer_name", "email", "phone"]

_FIRST = ["Avery", "Jordan", "Riley", "Casey", "Morgan", "Taylor", "Quinn", "Rowan", "Sasha", "Noa"]
_LAST = ["Levi", "Patel", "Garcia", "Kim", "Novak", "Okafor", "Silva", "Cohen", "Muller", "Tanaka"]
_PRODUCTS = [("P-100", "Sensor kit", 49.0), ("P-200", "Gateway", 199.0), ("P-300", "Cable pack", 12.5),
             ("P-400", "Dashboard licence", 99.0), ("P-500", "Support plan", 299.0)]


def make_orders(n: int = 2000, seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    first = rng.choice(_FIRST, n)
    last = rng.choice(_LAST, n)
    product_idx = rng.integers(0, len(_PRODUCTS), n)
    quantity = rng.integers(1, 20, n)
    df = pd.DataFrame({
        "order_id": [f"O-{100000 + i}" for i in range(n)],
        "order_date": pd.Timestamp("2026-10-01") + pd.to_timedelta(rng.integers(0, 60, n), unit="D"),
        "customer_name": [f"{f} {l}" for f, l in zip(first, last)],
        "email": [f"{f.lower()}.{l.lower()}{i % 97}@example.com" for i, (f, l) in enumerate(zip(first, last))],
        "phone": [f"+1-555-{rng.integers(100, 999)}-{rng.integers(1000, 9999)}" for _ in range(n)],
        "country": rng.choice(VALID_COUNTRIES, n),
        "product_id": [_PRODUCTS[i][0] for i in product_idx],
        "quantity": quantity,
        "unit_price": [_PRODUCTS[i][2] for i in product_idx],
    })
    # Data quality problems the agent has to find and fix.
    bad_country = rng.choice(n, 35, replace=False)
    df.loc[bad_country, "country"] = rng.choice(INVALID_COUNTRIES, len(bad_country))
    bad_qty = rng.choice(np.setdiff1d(np.arange(n), bad_country), 20, replace=False)
    df.loc[bad_qty, "quantity"] = rng.choice([0, -1, -3], len(bad_qty))
    df["total"] = (df["quantity"] * df["unit_price"]).round(2)
    duplicates = df.sample(60, random_state=seed)
    df = pd.concat([df, duplicates]).sample(frac=1, random_state=seed).reset_index(drop=True)
    df["order_date"] = df["order_date"].dt.strftime("%Y-%m-%d")
    return df


def make_products() -> pd.DataFrame:
    return pd.DataFrame(_PRODUCTS, columns=["product_id", "name", "unit_price"])


def to_csv_bytes(df: pd.DataFrame) -> bytes:
    return df.to_csv(index=False).encode()


def from_csv_bytes(data: bytes) -> pd.DataFrame:
    # keep_default_na=False keeps empty country codes as "" instead of NaN,
    # so they are treated as invalid values rather than missing ones.
    return pd.read_csv(io.BytesIO(data), keep_default_na=False)
