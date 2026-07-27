"""
HM_40_Hmbr_Margin_Cost.py – 30-Day Margin Analysis for HMBR (100001)

100001 is a pure importer — no manufacturing orders exist.
Cost is pulled from imtrn (inventory transactions) joined to sales (opdor/opddt),
matching the same join logic used in the streamlit overall margin analysis.
"""

import os
import sys
import pandas as pd
from datetime import datetime, timedelta
from sqlalchemy import create_engine, text
from dotenv import load_dotenv


# === 1. Load Environment Variables ===
load_dotenv()

ZID = 100001
print(f"Processing margin cost for ZID={ZID} (HMBR)")


# === 2. Add project root to Python path ===
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)


# === 3. Import shared modules ===
from mail import send_mail, get_email_recipients
from project_config import DATABASE_URL


# === 4. Create DB engine ===
engine = create_engine(DATABASE_URL)


# === 5. Suppress warnings ===
import warnings
warnings.filterwarnings('ignore', category=pd.errors.DtypeWarning)
pd.options.mode.chained_assignment = None


# === 6. Date Setup ===
THIRTY_DAYS_AGO = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")
TODAY_STR = datetime.now().strftime("%Y-%m-%d")
print(f"Date range: {THIRTY_DAYS_AGO} to {TODAY_STR}")


# === 7. Fetch sales + imtrn cost in a single query ===
def get_margin_data(zid, start_date):
    """
    Join opdor/opddt/imtrn/caitem to get sales qty, sales amount, and COGS
    per item for the last 30 days.

    imtrn.xval is the total cost value for each sales line (not unit cost).
    imtrn.xqty is the quantity issued, which should match opddt.xqty.
    """
    query = text("""
        SELECT
            opddt.xitem,
            caitem.xdesc,
            SUM(opddt.xqty)     AS total_qty_sold,
            SUM(opddt.xlineamt) AS net_sales_amt,
            SUM(imtrn.xqty)     AS mo_qty,
            SUM(imtrn.xval)     AS total_cogs
        FROM opdor
        JOIN opddt  ON opdor.xdornum = opddt.xdornum
                   AND opdor.zid     = opddt.zid
        LEFT JOIN imtrn ON opdor.xdornum  = imtrn.xdocnum
                       AND opddt.xdornum  = imtrn.xdocnum
                       AND opddt.xitem    = imtrn.xitem
                       AND opddt.zid      = imtrn.zid
                       AND opdor.zid      = imtrn.zid
                       AND opddt.xrow     = imtrn.xdocrow
        JOIN caitem ON opddt.xitem = caitem.xitem
                   AND opddt.zid   = caitem.zid
        WHERE opdor.zid   = :zid
          AND opdor.xdate >= :start_date
        GROUP BY opddt.xitem, caitem.xdesc
        HAVING SUM(opddt.xlineamt) > 0
        ORDER BY opddt.xitem
    """)
    df = pd.read_sql(query, engine, params={'zid': zid, 'start_date': start_date})
    return df


# === 8. Data Pipeline ===
print("Fetching sales and cost data...")
df = get_margin_data(ZID, THIRTY_DAYS_AGO)

if df.empty:
    raise ValueError("No sales data found for the last 30 days.")

print(f"Found {len(df)} items.")

# Fill NULLs from LEFT JOIN (items with no matching imtrn record)
df['total_cogs'] = df['total_cogs'].fillna(0.0)
df['mo_qty']     = df['mo_qty'].fillna(0.0)


# === 9. Derived Columns ===
df['avg_sale_price'] = (
    df['net_sales_amt'] / df['total_qty_sold'].replace(0, pd.NA)
).round(2)

# Average unit cost = total COGS / qty sold
df['mo_cost'] = (
    df['total_cogs'] / df['total_qty_sold'].replace(0, pd.NA)
).round(2)

df['gross_margin']  = (df['net_sales_amt'] - df['total_cogs']).round(2)
df['avg_costing_%'] = (
    (df['mo_cost'] * 100) / df['avg_sale_price'].replace(0, pd.NA)
).round(2)

df = df.round(2)


# === 10. Final Column Order ===
COLS = [
    'xitem', 'xdesc',
    'total_qty_sold', 'net_sales_amt', 'avg_sale_price',
    'mo_cost', 'mo_qty', 'total_cogs',
    'gross_margin', 'avg_costing_%'
]
df = df[COLS].sort_values('gross_margin', ascending=False).reset_index(drop=True)


# === 11. Add Total Row ===
def add_total_row(df):
    numeric_cols = df.select_dtypes(include='number').columns
    total = df[numeric_cols].sum().to_frame().T
    total['xitem'] = 'Total'
    total['xdesc'] = 'Total'
    for col in df.columns:
        if col not in total.columns:
            total[col] = None
    total = total[df.columns]
    # Per-unit averages and ratios don't sum meaningfully
    total['avg_sale_price'] = None
    total['mo_cost']        = None
    total['avg_costing_%']  = None
    return pd.concat([df, total], ignore_index=True)

final_df = add_total_row(df)


# === 12. Export to Excel ===
OUTPUT_FILE = "H_40_Hmbr_Margin_Cost.xlsx"
final_df.to_excel(OUTPUT_FILE, index=False, engine='openpyxl')
print(f"Exported to {OUTPUT_FILE}")


# === 13. Send Email ===
try:
    recipients = get_email_recipients(os.path.splitext(os.path.basename(__file__))[0])
    print(f"Recipients: {recipients}")
except Exception as e:
    print(f"Failed to get recipients: {e}. Using fallback.")
    recipients = ["ithmbrbd@gmail.com"]

subject = f"H_40 HMBR Margin Cost Report – {TODAY_STR}"
body_text = "Please find the 30-day margin analysis for HMBR import items."

html_df_list = [
    (add_total_row(df), "HMBR 30-Day Margin Analysis (Import Cost)")
]

send_mail(
    subject=subject,
    bodyText=body_text,
    attachment=[OUTPUT_FILE],
    recipient=recipients,
    html_body=html_df_list
)


# === 14. Cleanup ===
engine.dispose()
print("H_40 completed successfully.")
