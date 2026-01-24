"""
?? HM_XX_Salesman_Customer_Due_Report.py

PURPOSE:
    Salesman-wise customer due report with ERP-accurate balance
    and customer total sales (not salesman-wise).

OUTPUT COLUMNS:
    sp_id
    sp_name
    cus_id
    cus_name
    cus_balance
    cus_total_sale
    this_sp_sale
    this_sp_collection
    other_collection
    total_return
"""

import os
import sys
import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine
from dotenv import load_dotenv
import warnings

# ======================================================
# 1. ENV + PROJECT SETUP (UNCHANGED)
# ======================================================
load_dotenv()

try:
    ZID = int(os.environ["ZID_GULSHAN_TRADING"])
except Exception:
    raise RuntimeError("ZID_GULSHAN_TRADING missing or invalid")

PROJECT_NAME = "GULSHAN TRADING"
print(f"?? Processing: {PROJECT_NAME} | ZID={ZID}")

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from project_config import DATABASE_URL

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_recycle=1800
)

warnings.filterwarnings("ignore")
pd.set_option("display.float_format", "{:.2f}".format)

# ======================================================
# 2. DATE
# ======================================================
TILL_DATE = datetime.now().strftime("%Y-%m-%d")

# ======================================================
# 3. LOAD AR CUSTOMER DATA (ZID + PROJECT SAFE)
# ======================================================
query = """
SELECT
    d.xvoucher,
    h.xdate,
    d.xsub        AS cus_id,
    c.xshort      AS cus_name,
    d.xsp         AS sp_id,
    p.xname       AS sp_name,
    d.xprime
FROM gldetail d
JOIN glheader h
    ON d.xvoucher = h.xvoucher
   AND h.zid = d.zid
JOIN cacus c
    ON d.xsub = c.xcus
   AND c.zid = d.zid
LEFT JOIN prmst p
    ON d.xsp = p.xemp
   AND p.zid = d.zid
WHERE
    d.zid = %(zid)s
    AND d.xaccusage = 'AR'
    AND d.xaccsource = 'Customer'
    AND d.xproj = %(project)s
    AND d.xvoucher NOT LIKE '%%OB%%'
    AND h.xdate <= %(till_date)s
"""

df = pd.read_sql(
    query,
    engine,
    params={
        "zid": ZID,
        "project": PROJECT_NAME,
        "till_date": TILL_DATE
    }
)

if df.empty:
    raise RuntimeError("? No AR customer data found")

# ======================================================
# 4. CLASSIFY VOUCHERS
# ======================================================
def classify(v):
    if v.startswith(("IN", "DO")):
        return "SALE"
    if v.startswith(("RCT", "BRCT")):
        return "COLLECTION"
    if v.startswith(("SRJV", "SRT")):
        return "RETURN"
    return "OTHER"

df["txn_type"] = df["xvoucher"].apply(classify)

# ======================================================
# 5. ERP-ACCURATE CUSTOMER BALANCE
# ======================================================
cust_balance = (
    df.groupby(["cus_id", "cus_name"])["xprime"]
    .sum()
    .reset_index(name="cus_balance")
)

# ======================================================
# 6. CUSTOMER TOTAL SALE (NOT SP-WISE)  ? NEW
# ======================================================
cus_total_sale = (
    df[df["txn_type"] == "SALE"]
    .groupby(["cus_id", "cus_name"])["xprime"]
    .sum()
    .reset_index(name="cus_total_sale")
)

# ======================================================
# 7. SALESMAN SALES
# ======================================================
sales = (
    df[(df.txn_type == "SALE") & (df.sp_id.notna()) & (df.sp_id != "")]
    .groupby(["sp_id", "sp_name", "cus_id", "cus_name"])["xprime"]
    .sum()
    .reset_index(name="this_sp_sale")
)

# ======================================================
# 8. COLLECTIONS
# ======================================================
collections = df[df.txn_type == "COLLECTION"]

this_sp_collection = (
    collections[(collections.sp_id.notna()) & (collections.sp_id != "")]
    .groupby(["sp_id", "sp_name", "cus_id"])["xprime"]
    .sum()
    .abs()
    .reset_index(name="this_sp_collection")
)

total_collection = (
    collections.groupby("cus_id")["xprime"]
    .sum()
    .abs()
    .reset_index(name="total_collection")
)

# ======================================================
# 9. RETURNS
# ======================================================
returns = (
    df[df.txn_type == "RETURN"]
    .groupby("cus_id")["xprime"]
    .sum()
    .abs()
    .reset_index(name="total_return")
)

# ======================================================
# 10. FINAL MERGE
# ======================================================
final = sales.merge(
    cus_total_sale,
    on=["cus_id", "cus_name"],
    how="left"
)

final = final.merge(
    this_sp_collection,
    on=["sp_id", "sp_name", "cus_id"],
    how="left"
)

final = final.merge(total_collection, on="cus_id", how="left")
final = final.merge(returns, on="cus_id", how="left")
final = final.merge(cust_balance, on=["cus_id", "cus_name"], how="left")

final.fillna(0, inplace=True)

# ======================================================
# 11. OTHER COLLECTION
# ======================================================
final["other_collection"] = (
    final["total_collection"] - final["this_sp_collection"]
)

# ======================================================
# 12. FINAL COLUMN ORDER
# ======================================================
final = final[[
    "sp_id",
    "sp_name",
    "cus_id",
    "cus_name",
    "cus_balance",
    "cus_total_sale",      # ? NEW COLUMN
    "this_sp_sale",
    "this_sp_collection",
    "other_collection",
    "total_return"
]]

final.sort_values(["sp_id", "cus_id"], inplace=True)

# ======================================================
# 13. EXPORT
# ======================================================
with pd.ExcelWriter("salesman_customer_due.xlsx", engine="openpyxl") as writer:
    final.to_excel(writer, sheet_name="Salesman_Customer_Due", index=False)

print("? Salesman-wise Customer Due Report generated with cus_total_sale")
