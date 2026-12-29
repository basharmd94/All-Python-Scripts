"""
HM_12_1_Refresh_Materialized_Views.py

PURPOSE:
- Refresh materialized views
- Run ANALYZE after each refresh for query planner optimization
"""

import os
import sys
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

# === 1. Load Environment Variables ===
load_dotenv()

# === 2. Setup Python Path ===
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

# === 3. Imports ===
from project_config import DATABASE_URL

# === 4. DB Engine ===
engine = create_engine(DATABASE_URL)

# === 5. Materialized Views (Dependency Order Matters) ===
MATERIALIZED_VIEWS = [
    "mv_sales_line_items", "mv_sales_daily_item",
    "mv_collection_vouchers", "mv_ar_vouchers",
    "mv_ar_transactions", "mv_purchase_batches",
    "mv_gl_overhead_daily", "mv_returns_daily_item",
    "mv_stock_movement", "mv_issues_daily_item"
]

# === 6. Core Function ===
def refresh_materialized_views():
    try:
        with engine.begin() as conn:
            for view in MATERIALIZED_VIEWS:
                print(f"\n🔄 Refreshing: {view}")

                # 1. Refresh MV
                conn.execute(text(f"REFRESH MATERIALIZED VIEW {view};"))
                print(f"✅ Refreshed: {view}")

                # 2. Analyze MV
                conn.execute(text(f"ANALYZE {view};"))
                print(f"📊 Analyzed: {view}")

    except Exception as e:
        print(f"❌ Error: {e}")
        sys.exit(1)

# === 7. Main ===
if __name__ == "__main__":
    print("🚀 HM_12_1: Sync Started")

    refresh_materialized_views()

    print("✅ HM_12_1: Sync Completed")