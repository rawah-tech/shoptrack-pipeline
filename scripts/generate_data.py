from pathlib import Path
import random

import pandas as pd
from faker import Faker


fake = Faker()
random.seed(42)
Faker.seed(42)

BASE_DIR = Path(__file__).resolve().parents[1]
LANDING_DIR = BASE_DIR / "data" / "landing"
LANDING_DIR.mkdir(parents=True, exist_ok=True)


def generate_branch_data(branch_name: str, num_rows: int) -> pd.DataFrame:
    rows = []
    statuses = ["completed", "pending", "returned"]

    for i in range(num_rows):
        row = {
            "transaction_id": f"{branch_name[:1].upper()}-{100000 + i}",
            "product_name": fake.word().title(),
            "quantity": random.randint(1, 10),
            "unit_price": round(random.uniform(5.0, 500.0), 2),
            "sale_date": fake.date_between(start_date="-7d", end_date="today").isoformat(),
            "status": random.choice(statuses),
        }
        rows.append(row)

    df = pd.DataFrame(rows)

    bad_row_count = max(1, int(len(df) * 0.05))
    bad_indices = random.sample(range(len(df)), bad_row_count)

    for idx in bad_indices:
        issue_type = random.choice(["null_quantity", "negative_price", "duplicate_transaction"])

        if issue_type == "null_quantity":
            df.loc[idx, "quantity"] = None

        elif issue_type == "negative_price":
            df.loc[idx, "unit_price"] = -abs(df.loc[idx, "unit_price"])

        elif issue_type == "duplicate_transaction":
            duplicate_source_index = random.randint(0, len(df) - 1)
            df.loc[idx, "transaction_id"] = df.loc[duplicate_source_index, "transaction_id"]

    return df


def print_quality_summary(file_name: str, df: pd.DataFrame) -> None:
    null_quantity_count = int(df["quantity"].isna().sum())
    negative_price_count = int((df["unit_price"] < 0).sum())
    duplicate_transaction_count = int(df["transaction_id"].duplicated().sum())

    print(f"\nQuality summary for {file_name}")
    print("-" * 50)
    print(f"Total rows: {len(df)}")
    print(f"Null quantity rows: {null_quantity_count}")
    print(f"Negative unit_price rows: {negative_price_count}")
    print(f"Duplicate transaction_id rows: {duplicate_transaction_count}")


def main() -> None:
    file_plan = {
        "sales_north.csv": ("North", 500),
        "sales_south.csv": ("South", 400),
        "sales_west.csv": ("West", 350),
    }

    for filename, (branch_name, row_count) in file_plan.items():
        df = generate_branch_data(branch_name, row_count)
        output_path = LANDING_DIR / filename
        df.to_csv(output_path, index=False)

        print(f"\nCreated {filename} with {len(df)} rows at {output_path}")
        print_quality_summary(filename, df)


if __name__ == "__main__":
    main()