"""
🚀 HM_12_Refresh_Materialized_View.py – Refresh final_items_view

📌 PURPOSE:
- Refresh the materialized view `final_items_view`
"""

import os
import sys
from sqlalchemy import create_engine
from dotenv import load_dotenv


# === 1. Load Environment Variables from .env ===
load_dotenv()


# === 2. Add root (E:\) to Python path ===
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)


# === 3. Import shared modules ===
from project_config import DATABASE_URL


# === 4. Create engine using shared DATABASE_URL ===
engine = create_engine(DATABASE_URL)


# === 5. Function: Refresh Materialized View ===
def refresh_materialized_view():
    """Refresh the materialized view `final_items_view`."""
    try:
        print("🔄 Refreshing materialized view 'final_items_view'...")
        with engine.begin() as conn:
            # Execute refresh
            conn.execute("REFRESH MATERIALIZED VIEW final_items_view;")
        print("✅ Materialized view refreshed successfully.")
    except Exception as e:
        print(f"❌ Error refreshing materialized view: {e}")
        sys.exit(1)


# === 6. Main Execution ===
if __name__ == "__main__":
    print("🚀 HM_12: Sync Started")
    refresh_materialized_view()
    print("✅ HM_12: Sync Completed.")