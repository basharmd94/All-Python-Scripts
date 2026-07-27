"""
🚀 H_41_GI_Margin_Cost.py – 30-Day Margin Analysis for GI Corporation

📌 PURPOSE:
    - Use MO cost if produced recently
    - Use last MO cost if not produced
    - Export to Excel + send HTML email
"""

import os
import sys
import pandas as pd
from datetime import datetime, timedelta
from sqlalchemy import create_engine, text
from dotenv import load_dotenv


# === 1. Load Environment Variables from .env ===
load_dotenv()

try:
    ZID = 100000
except KeyError:
    raise RuntimeError("❌ ZID_GI not found in .env")

print(f"📌 Processing margin cost for ZID={ZID} (GI)")


# === 2. Add root (E:\) to Python path ===
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)


# === 3. Import shared modules ===
from mail import send_mail, get_email_recipients
from project_config import DATABASE_URL


# === 4. Create engine using shared DATABASE_URL ===
engine = create_engine(DATABASE_URL)


# === 5. Suppress warnings ===
import warnings
warnings.filterwarnings('ignore', category=pd.errors.DtypeWarning)
pd.options.mode.chained_assignment = None


# === 6. Date Setup ===
THIRTY_DAYS_AGO = (datetime.now() - timedelta(days=30)).strftime("%Y-%m-%d")
TODAY_STR = datetime.now().strftime("%Y-%m-%d")


# === 7. Fetch Sales (Net, No Discount) ===
def get_sales(zid, start_date):
    """Fetch FZ items sold in last 30 days."""
    query = text("""
        SELECT
            opodt.xitem,
            caitem.xdesc,
            SUM(opodt.xqtyord) AS total_qty_sold,
            SUM(opodt.xlineamt) AS net_sales_amt
        FROM opord
        JOIN opodt ON opord.xordernum = opodt.xordernum
        JOIN caitem ON opodt.xitem = caitem.xitem
        WHERE opord.zid = :zid
          AND opodt.zid = :zid
          AND caitem.zid = :zid
          AND opord.xdate >= :start_date
        GROUP BY opodt.xitem, caitem.xdesc
        HAVING SUM(opodt.xlineamt) > 0
        ORDER BY opodt.xitem
    """)
    df = pd.read_sql(query, engine, params={'zid': zid, 'start_date': start_date})
    if not df.empty:
        df['avg_sale_price'] = (df['net_sales_amt'] / df['total_qty_sold']).round(2)
    return df



# === 8. Fetch MO Cost (Last 30 Days) ===
def get_mo_details(zid, start_date):
    """Get MO cost for items produced in last 30 days using aggregate-first logic."""
    query = text("""
        SELECT
            m.xitem,
            -- Sum the total material cost first, then divide by qty produced
            (costs.total_material_cost / NULLIF(m.xqtyprd, 0)) AS mo_cost,
            m.xqtyprd AS mo_qty,
            m.xmoord,
            m.xdatemo
        FROM moord m
        JOIN (
            -- Subquery calculates the exact material total for each MO
            SELECT 
                xmoord, 
                zid, 
                SUM(xqty * xrate) AS total_material_cost
            FROM moodt
            WHERE zid = :zid
            GROUP BY xmoord, zid
        ) costs ON m.xmoord = costs.xmoord AND m.zid = costs.zid
        WHERE m.zid = :zid
          AND m.xdatemo >= :start_date
        ORDER BY m.xitem, m.xdatemo DESC
    """)
    
    df = pd.read_sql(query, engine, params={'zid': zid, 'start_date': start_date})
    
    if not df.empty:
        # Ensure we are using floats for the rounding
        df['mo_cost'] = df['mo_cost'].astype(float).round(2)
        
    return df

# === 9. Fetch Last MO Cost (For Items Not Made Recently) ===
def get_last_mo_cost(zid, items):
    """Get latest MO cost for items using aggregate-first logic to avoid row duplication."""
    if not items:
        return pd.DataFrame(columns=['xitem', 'mo_cost', 'mo_qty'])
    
    # We use a Subquery (costs) to sum moodt values first.
    # Then join to moord to get the production quantity (xqtyprd) and date (xdatemo).
    query = text("""
        SELECT 
            m.xitem,
            m.xdatemo,
            (costs.total_material_cost / NULLIF(m.xqtyprd, 0)) AS mo_cost,
            m.xqtyprd AS mo_qty
        FROM moord m
        JOIN (
            SELECT 
                xmoord, 
                zid, 
                SUM(xqty * xrate) AS total_material_cost
            FROM moodt
            WHERE zid = :zid
            GROUP BY xmoord, zid
        ) costs ON m.xmoord = costs.xmoord AND m.zid = costs.zid
        WHERE m.zid = :zid
          AND m.xitem IN :items
        ORDER BY m.xdatemo DESC
    """)
    
    df = pd.read_sql(query, engine, params={'zid': zid, 'items': tuple(items)})
    
    if not df.empty:
        # Sort by date descending (already done in SQL, but good to ensure)
        df = df.sort_values('xdatemo', ascending=False)
        # Drop older entries for the same item, keeping the most recent date
        df = df.drop_duplicates(subset='xitem', keep='first')
        # Round the final calculated unit cost
        df['mo_cost'] = df['mo_cost'].astype(float).round(2)
        
    return df[['xitem', 'mo_cost', 'mo_qty']]

# === 10. Data Pipeline ===
print("📊 Fetching sales data...")
df_sales = get_sales(ZID, THIRTY_DAYS_AGO)
if df_sales.empty:
    raise ValueError("❌ No sales data found for FZ items.")

print("📊 Fetching MO cost data...")
df_mo = get_mo_details(ZID, THIRTY_DAYS_AGO)
df_mo_cost = df_mo.groupby('xitem').agg({'mo_cost': 'mean', 'mo_qty': 'sum'}).reset_index().round(2)

# Merge sales with MO cost
df_margin = pd.merge(df_sales, df_mo_cost, on='xitem', how='left').fillna(0)

# Split: with and without recent MO
df_with_mo = df_margin[df_margin['mo_cost'] != 0].copy()
df_without_mo = df_margin[df_margin['mo_cost'] == 0].copy()

# Drop mo_cost/mo_qty only if they exist (safe)
df_without_mo = df_without_mo.drop(columns=['mo_cost', 'mo_qty'], errors='ignore')

# Get last MO cost for items without recent production
items_without_mo = df_without_mo['xitem'].tolist()
df_last_mo = get_last_mo_cost(ZID, items_without_mo)
df_with_last_mo = pd.merge(df_without_mo, df_last_mo, on='xitem', how='left')
df_with_last_mo['mo_cost'] = df_with_last_mo['mo_cost'].fillna(0.0)
df_with_last_mo['mo_qty'] = df_with_last_mo['mo_qty'].fillna(0.0)


# === 11. Margin Calculation ===
def calculate_margins(df):
    """Safely calculate margins even if mo_cost is missing."""
    df = df.copy()
    for col in ['mo_cost', 'total_qty_sold', 'net_sales_amt']:
        if col not in df.columns:
            df[col] = 0.0
    df['total_cogs'] = (df['total_qty_sold'] * df['mo_cost']).round(2)
    df['gross_margin'] = (df['net_sales_amt'] - df['total_cogs']).round(2)
    return df

df_with_mo = calculate_margins(df_with_mo)
df_with_last_mo = calculate_margins(df_with_last_mo)


# === 12. Combine All & Add Total Row ===
df_all = pd.concat([df_with_mo, df_with_last_mo], ignore_index=True)
df_all = calculate_margins(df_all)

def add_total_row(df):
    numeric_cols = df.select_dtypes(include='number').columns
    total = df[numeric_cols].sum().to_frame().T
    total['xitem'] = 'Total'
    total['xdesc'] = 'Total'
    for col in df.columns:
        if col not in total.columns:
            total[col] = None
    total = total[df.columns]
    return pd.concat([df, total], ignore_index=True)

df_all_with_total = add_total_row(df_all)
df_all_with_total['avg_costing_%'] = 0.0
mask = df_all_with_total['xitem'] != 'Total'
df_all_with_total.loc[mask, 'avg_costing_%'] = (
    (df_all_with_total.loc[mask, 'mo_cost'] * 100) / df_all_with_total.loc[mask, 'avg_sale_price']
).round(2)

# Sort: highest margin first, total at end
data_rows = df_all_with_total[df_all_with_total['xitem'] != 'Total'].sort_values('gross_margin', ascending=False)
final_df = pd.concat([data_rows, df_all_with_total[df_all_with_total['xitem'] == 'Total']], ignore_index=True)
final_df = final_df.round(2)


# === 14. Export to Excel ===
OUTPUT_FILE = f"H_40_1_GI_Margin_Cost.xlsx"
final_df.to_excel(OUTPUT_FILE, index=False, engine='openpyxl')
print(f"✅ Exported to {OUTPUT_FILE}")


# === 15. Send Email ===
try:
    # recipients = get_email_recipients(os.path.splitext(os.path.basename(__file__))[0])
    recipients =  get_email_recipients(os.path.splitext(os.path.basename(__file__))[0])
    print(f"📬 Recipients: {recipients}")
except Exception as e:
    print(f"⚠️ Failed to get recipients: {e}. Using fallback.")
    recipients = ["ithmbrbd@gmail.com"]

subject = f"HM_41 GI Margin Cost Report – {TODAY_STR}"
body_text = "Please find the 30-day margin analysis for GI Corporation items."

# Prepare HTML tables with subtotal
def prepare_email_table(df):
    return add_total_row(df.sort_values('gross_margin', ascending=False)) if not df.empty else df

html_df_list = [
    (prepare_email_table(df_with_mo), "Items with recent production"),
    (prepare_email_table(df_with_last_mo), "Items using last MO cost"),
]

send_mail(
    subject=subject,
    bodyText=body_text,
    attachment=[OUTPUT_FILE],
    recipient=recipients,
    html_body=html_df_list
)


# === 16. Cleanup ===
engine.dispose()
print("✅ H_41 completed successfully.")