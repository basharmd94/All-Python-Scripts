# -*- coding: utf-8 -*-
"""
HM_28_Inventory_Value_By_Warehouse.py - Monthly Inventory Value Report

PURPOSE:
    - Generate monthly inventory valuation report by warehouse (xwh)
    - One sheet per business: GI, HMBR, Zepto, Grocery, Packaging, etc.
    - Logic: If current month <= 6, show last 6 months. Else show Jan to Current.
    - Export to Excel and send via email
"""

import os
import sys
import pandas as pd
from datetime import datetime
import calendar
from dotenv import load_dotenv
from sqlalchemy import text

# 1. Load Environment and Setup
load_dotenv()

try:
    ZID_MAP = {
        int(os.environ["ZID_GI"]): "GI Corporation",
        int(os.environ["ZID_GULSHAN_TRADING"]): "GULSHAN TRADING",
        int(os.environ["ZID_ZEPTO_CHEMICALS"]): "Zepto Chemicals",
        int(os.environ["ZID_HMBR_GROCERY"]): "HMBR Grocery Shop",
        int(os.environ["ZID_HMBR_ONLINE_SHOP"]): "Sales Warehouse Online Shop",
        int(os.environ["ZID_GULSHAN_PACKAGING"]): "Gulshan Packaging"
    }
except KeyError as e:
    raise RuntimeError(f"Missing ZID in .env: {e}")

NOW = datetime.now()
CURRENT_YEAR = NOW.year
CURRENT_MONTH = NOW.month
OUTPUT_FILE = f"HM_28_Inventory_Value_{CURRENT_YEAR}.xlsx"

# 2. Add Root and Import Shared Modules
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from project_config import engine
from mail import send_mail, get_email_recipients

# 3. Helper Functions
def last_day_of_month(year: int, month: int) -> int:
    """Returns the last day of the given month."""
    return calendar.monthrange(year, month)[1]

def get_inventory_value_by_warehouse(zid: int, as_of_date: str):
    """Fetch total inventory value per warehouse (xwh) up to a given date."""
    query = """
        SELECT 
            xwh,
            COALESCE(SUM(xval * xsign), 0) AS value
        FROM imtrn
        WHERE zid = :zid 
          AND xdate <= :as_of_date
        GROUP BY xwh
        ORDER BY xwh
    """
    return pd.read_sql(text(query), engine, params={
        'zid': zid,
        'as_of_date': as_of_date
    })

# 4. Logic: Define Time Window (Rolling 6 Months vs Year-to-Date)
target_months = []

if CURRENT_MONTH <= 6:
    # Get last 6 months (rolling window)
    for i in range(5, -1, -1):
        m = CURRENT_MONTH - i
        y = CURRENT_YEAR
        while m <= 0:
            m += 12
            y -= 1
        target_months.append((y, m))
else:
    # From January of current year to current month
    for m in range(1, CURRENT_MONTH + 1):
        target_months.append((CURRENT_YEAR, m))

# 5. Generate Monthly Inventory Report
print("Generating monthly inventory value report...")

with pd.ExcelWriter(OUTPUT_FILE, engine="xlsxwriter") as writer:
    for zid, business_name in ZID_MAP.items():
        print(f"Processing: {business_name} (ZID={zid})")
        monthly_data = pd.DataFrame()

        for y, m in target_months:
            last_day = last_day_of_month(y, m)
            query_date = f"{y}-{m:02d}-{last_day}"
            month_label = f"{calendar.month_name[m]}-{str(y)[-2:]}"

            try:
                df_month = get_inventory_value_by_warehouse(zid=zid, as_of_date=query_date)
                df_month.rename(columns={"value": month_label}, inplace=True)
                
                if monthly_data.empty:
                    monthly_data = df_month
                else:
                    monthly_data = pd.merge(monthly_data, df_month, on="xwh", how="outer")
            except Exception as e:
                print(f"Error fetching data for {business_name}, {month_label}: {e}")

        if not monthly_data.empty:
            # Clean up: fill NaN with 0
            monthly_data.fillna(0, inplace=True)
            # Excel-safe sheet name (max 31 chars)
            safe_sheet_name = business_name[:31]
            monthly_data.to_excel(writer, sheet_name=safe_sheet_name, index=False)

print(f"Inventory report saved: {OUTPUT_FILE}")

# 6. Send Email
print("Preparing email...")

try:
    report_name = os.path.splitext(os.path.basename(__file__))[0]
    recipients = get_email_recipients(report_name)
except Exception as e:
    print(f"Warning: Failed to fetch recipients: {e}")
    recipients = ["ithmbrbd@gmail.com"]

start_label = f"{calendar.month_name[target_months[0][1]]} {target_months[0][0]}"
end_label = f"{calendar.month_name[target_months[-1][1]]} {target_months[-1][0]}"

subject = f"HM_28 - Inventory Value by Warehouse ({end_label})"

# HTML Email Body
business_list = "".join(f"<li><strong>{name}</strong> (ZID={zid})</li>" for zid, name in ZID_MAP.items())

body_text = f"""Dear Sir,

Please find the Monthly Inventory Value Report by Warehouse (xwh) attached.

Reporting Mode: {'Rolling 6 Months' if CURRENT_MONTH <= 6 else 'Year-to-Date'}
Period: {start_label} to {end_label}

Businesses Included:
{business_list}
"""
# Send email
try:
    send_mail(
        subject=subject,
        bodyText=body_text,
        attachment=[OUTPUT_FILE],
        recipient=recipients
    )
    print("Email sent successfully.")
except Exception as e:
    print(f"Failed to send email: {e}")
    raise