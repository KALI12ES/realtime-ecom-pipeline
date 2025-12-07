from pathlib import Path
import pandas as pd

RAW_BASE = Path("data/raw/ecom_events")
CURATED_BASE = Path("data/curated")


def load_raw_events() -> pd.DataFrame | None:
    """Load all raw parquet files from the raw layer into a single DataFrame."""
    if not RAW_BASE.exists():
        print(f"[WARN] Raw base path does not exist: {RAW_BASE}")
        return None

    files = list(RAW_BASE.rglob("*.parquet"))
    if not files:
        print(f"[WARN] No parquet files found under: {RAW_BASE}")
        return None

    print(f"[INFO] Found {len(files)} raw parquet files. Loading...")
    dfs = [pd.read_parquet(f) for f in files]
    df = pd.concat(dfs, ignore_index=True)
    print(f"[INFO] Loaded {len(df)} rows from raw layer.")
    return df


def build_daily_product_revenue(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate daily revenue and quantity per product & country."""
    purchases = df[df["event_type"] == "purchase"].copy()
    if purchases.empty:
        print("[WARN] No purchase events found.")
        return pd.DataFrame()

    purchases["line_revenue"] = purchases["price"] * purchases["quantity"]

    grouped = (
        purchases.groupby(["event_date", "product_id", "country"], dropna=True)
        .agg(
            total_revenue=("line_revenue", "sum"),
            total_quantity=("quantity", "sum"),
            order_count=("order_id", "nunique"),
        )
        .reset_index()
    )

    print(f"[INFO] Built daily_product_revenue with {len(grouped)} rows.")
    return grouped


def build_daily_funnel(df: pd.DataFrame) -> pd.DataFrame:
    """Compute simple funnel metrics per day."""
    if df.empty:
        return pd.DataFrame()

    funnel = (
        df.groupby(["event_date", "event_type"])
        .size()
        .reset_index(name="event_count")
    )

    # Pivot to columns: page_view, add_to_cart, purchase
    pivoted = funnel.pivot_table(
        index="event_date",
        columns="event_type",
        values="event_count",
        fill_value=0,
    ).reset_index()

    # Flatten column names
    pivoted.columns = [
        "event_date"
        if c == "event_date"
        else f"count_{c}"
        for c in pivoted.columns
    ]

    print(f"[INFO] Built daily_funnel with {len(pivoted)} rows.")
    return pivoted


def main():
    CURATED_BASE.mkdir(parents=True, exist_ok=True)

    df = load_raw_events()
    if df is None or df.empty:
        print("[ERROR] No raw data to process. Exiting.")
        return

    # 1) Daily product revenue
    daily_product_revenue = build_daily_product_revenue(df)
    if not daily_product_revenue.empty:
        out_path = CURATED_BASE / "daily_product_revenue.parquet"
        daily_product_revenue.to_parquet(out_path, index=False)
        print(f"[INFO] Wrote daily_product_revenue to {out_path}")

    # 2) Daily funnel metrics
    daily_funnel = build_daily_funnel(df)
    if not daily_funnel.empty:
        out_path = CURATED_BASE / "daily_funnel_metrics.parquet"
        daily_funnel.to_parquet(out_path, index=False)
        print(f"[INFO] Wrote daily_funnel_metrics to {out_path}")


if __name__ == "__main__":
    main()
