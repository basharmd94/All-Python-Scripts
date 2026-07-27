"""
📊 HM_39_Salesman_Wise_Net_Sales.py – 3-Month Salesman Sales Report (3 Businesses)

🚀 PURPOSE:
    - Salesman-wise gross, return, net sales for last 3 months
    - Generates 3 separate Excel files, one per business
    - Sends all 3 Excel files as attachments via email to management

🏢 BUSINESSES:
    - GI           (ZID=100000) → HM_39_GI_salesman_wise_net_sales.xlsx
    - HMBR         (ZID=100001) → HM_39_HMBR_salesman_wise_net_sales.xlsx
    - Zepto        (ZID=100005) → HM_39_Zepto_salesman_wise_net_sales.xlsx

📅 PERIOD:
    - Month 1 & 2 : full month (1st → last day)
    - Month 3     : 1st of current month → 1 days before today

📋 COLUMNS (example for April 2026):
    salesman_id, salesman_name,
    2026_Feb_gross, 2026_Feb_return, 2026_Feb_net,
    2026_Mar_gross, 2026_Mar_return, 2026_Mar_net,
    2026_Apr_gross, 2026_Apr_return, 2026_Apr_net
"""

# ======================================================
# 1. IMPORTS
# ======================================================
import os
import sys
import calendar
import warnings
import pandas as pd
from datetime import datetime, timedelta
from sqlalchemy import create_engine, text
from dotenv import load_dotenv

# ======================================================
# 2. ENVIRONMENT & PROJECT SETUP
# ======================================================
load_dotenv()

CURRENT_DIR  = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)

if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from project_config import DATABASE_URL
from mail import send_mail, get_email_recipients

warnings.filterwarnings("ignore")
pd.set_option("display.float_format", "{:.2f}".format)

BUSINESSES = {
    "GI":    {"zid": 100000, "file": "HM_39_GI_salesman_wise_net_sales.xlsx"},
    "HMBR":  {"zid": 100001, "file": "HM_39_HMBR_salesman_wise_net_sales.xlsx"},
    "Zepto": {"zid": 100005, "file": "HM_39_Zepto_salesman_wise_net_sales.xlsx"},
}

# ======================================================
# 3. DATABASE ENGINE
# ======================================================
engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_recycle=1800
)
print("🔗 Connected to database.")


# ======================================================
# 4. BUILD 3-MONTH DATE RANGES
# ======================================================
def build_month_ranges(n_months=3):
    """
    Returns list of dicts for last n months (oldest → newest).
    Current month : 1st → 1 days before today.
    Previous months: full month (1st → last day).
    """
    today  = datetime.now()
    ranges = []

    for i in range(n_months - 1, -1, -1):   # 2, 1, 0
        year  = today.year
        month = today.month - i
        while month <= 0:
            month += 12
            year  -= 1

        first_day = datetime(year, month, 1)
        label     = first_day.strftime("%Y_%b")   # e.g. "2026_Apr"

        if i == 0:
            last_day = today - timedelta(days=1)
        else:
            last_day = datetime(year, month, calendar.monthrange(year, month)[1])

        ranges.append({
            "label": label,
            "from":  first_day.strftime("%Y-%m-%d"),
            "to":    last_day.strftime("%Y-%m-%d"),
        })

    return ranges


MONTH_RANGES = build_month_ranges(3)

print("📅 Month ranges:")
for m in MONTH_RANGES:
    print(f"   {m['label']}: {m['from']} → {m['to']}")


# ======================================================
# 5. FETCH GROSS SALES
# ======================================================
def get_gross_sales(zid, frm_date, to_date):
    query = text("""
        SELECT
            opord.xsp           AS salesman_id,
            prmst.xname         AS salesman_name,
            SUM(opodt.xdtwotax) AS gross_sales_amt
        FROM opord
        JOIN opodt ON opord.xordernum = opodt.xordernum
        JOIN prmst ON opord.xsp       = prmst.xemp
        WHERE opord.zid   = :zid
          AND opodt.zid   = :zid
          AND prmst.zid   = :zid
          AND opord.xdate BETWEEN :frm_date AND :to_date
        GROUP BY opord.xsp, prmst.xname
        ORDER BY opord.xsp
    """)
    df = pd.read_sql(query, engine, params={
        'zid': zid, 'frm_date': frm_date, 'to_date': to_date
    })
    return df if not df.empty else pd.DataFrame(
        columns=['salesman_id', 'salesman_name', 'gross_sales_amt']
    )


# ======================================================
# 6. FETCH RETURNS – SR (opcrn / opcdt)
# ======================================================
def get_return_sr(zid, frm_date, to_date):
    query = text("""
        SELECT opcrn.xemp AS salesman_id, SUM(opcdt.xlineamt) AS sr_sum
        FROM opcrn
        JOIN opcdt ON opcrn.xcrnnum = opcdt.xcrnnum
        WHERE opcrn.zid   = :zid
          AND opcdt.zid   = :zid
          AND opcrn.xdate BETWEEN :frm_date AND :to_date
        GROUP BY opcrn.xemp
    """)
    df = pd.read_sql(query, engine, params={
        'zid': zid, 'frm_date': frm_date, 'to_date': to_date
    })
    return df if not df.empty else pd.DataFrame(columns=['salesman_id', 'sr_sum'])


# ======================================================
# 7. FETCH RETURNS – RECA (imtemptrn / imtemptdt)
# ======================================================
def get_return_reca(zid, frm_date, to_date):
    query = text("""
        SELECT imtemptrn.xemp AS salesman_id, SUM(imtemptdt.xlineamt) AS reca_sum
        FROM imtemptrn
        JOIN imtemptdt ON imtemptrn.ximtmptrn = imtemptdt.ximtmptrn
        WHERE imtemptrn.zid   = :zid
          AND imtemptdt.zid   = :zid
          AND imtemptrn.xdate BETWEEN :frm_date AND :to_date
          AND imtemptrn.ximtmptrn LIKE '%RECA%'
        GROUP BY imtemptrn.xemp
    """)
    df = pd.read_sql(query, engine, params={
        'zid': zid, 'frm_date': frm_date, 'to_date': to_date
    })
    return df if not df.empty else pd.DataFrame(columns=['salesman_id', 'reca_sum'])


# ======================================================
# 8. COMBINE SR + RECA → total_return_amt
# ======================================================
def get_total_return(zid, frm_date, to_date):
    sr   = get_return_sr(zid, frm_date, to_date)
    reca = get_return_reca(zid, frm_date, to_date)

    if sr.empty and reca.empty:
        return pd.DataFrame(columns=['salesman_id', 'total_return_amt'])

    df = pd.merge(sr, reca, on='salesman_id', how='outer').fillna(0)
    df['total_return_amt'] = df['sr_sum'] + df['reca_sum']
    return df[['salesman_id', 'total_return_amt']]


# ======================================================
# 9. BUILD SINGLE-MONTH BLOCK
# ======================================================
def get_month_block(zid, frm_date, to_date, label):
    """
    Returns DataFrame with columns:
        salesman_id, salesman_name,
        {label}_gross, {label}_return, {label}_net
    """
    gross   = get_gross_sales(zid, frm_date, to_date)
    returns = get_total_return(zid, frm_date, to_date)

    if gross.empty:
        return pd.DataFrame(columns=[
            'salesman_id', 'salesman_name',
            f'{label}_gross', f'{label}_return', f'{label}_net'
        ])

    df = pd.merge(gross, returns, on='salesman_id', how='left')
    df['total_return_amt'] = df['total_return_amt'].fillna(0)
    df['net_sales_amt']    = df['gross_sales_amt'] - df['total_return_amt']

    df = df.rename(columns={
        'gross_sales_amt':  f'{label}_gross',
        'total_return_amt': f'{label}_return',
        'net_sales_amt':    f'{label}_net',
    })

    return df[['salesman_id', 'salesman_name',
               f'{label}_gross', f'{label}_return', f'{label}_net']]


# ======================================================
# 10. BUILD FULL 3-MONTH REPORT FOR ONE BUSINESS
# ======================================================
def build_report(zid):
    """
    Merges 3 monthly blocks into a wide salesman-wise report.
    Salesmen missing in a month get 0 for that month.
    Final result sorted by salesman_id (ascending).
    """
    master = None

    for m in MONTH_RANGES:
        print(f"   ⏳ Fetching {m['label']} ({m['from']} → {m['to']})...")
        block = get_month_block(zid, m['from'], m['to'], m['label'])

        if master is None:
            master = block
        else:
            master = pd.merge(master, block, on=['salesman_id', 'salesman_name'], how='outer')

    if master is None or master.empty:
        return pd.DataFrame()

    master = master.fillna(0)
    master = master.sort_values('salesman_id').reset_index(drop=True)   # ← sorted by salesman code
    return master


# ======================================================
# 11. GENERATE EXCEL REPORTS FOR ALL BUSINESSES
# ======================================================
generated_files = []

for biz_name, biz_info in BUSINESSES.items():
    print(f"\n🏢 Processing: {biz_name} (ZID={biz_info['zid']})")

    report = build_report(biz_info['zid'])

    if report.empty:
        print(f"   ⚠️  No data found for {biz_name}, skipping export.")
        continue

    output_file = biz_info['file']

    with pd.ExcelWriter(output_file, engine='openpyxl') as writer:
        report.to_excel(writer, sheet_name='Sales', index=False)

    generated_files.append(output_file)
    print(f"   ✅ Saved: {output_file}  ({len(report)} salesman(s))")
    print(report.to_string(index=False))

print(f"\n📎 Files ready to send: {generated_files}")


# ======================================================
# 12. SEND EMAIL WITH ALL EXCEL ATTACHMENTS
# ======================================================
report_name = "HM_39_Salesman_Wise_Net_Sales"

try:
    recipients = get_email_recipients(report_name)
    print(f"📬 Management Recipients: {recipients}")
except Exception as e:
    print(f"⚠️  Fallback to default recipient: {e}")
    recipients = ["ithmbrbd@gmail.com","saleshmbrbd@gmail.com"]

period_label = f"{MONTH_RANGES[0]['from']} → {MONTH_RANGES[-1]['to']}"
subject      = f"HM_39 | Salesman Wise Net Sales (GI / HMBR / Zepto) | {period_label}"

body_text = f"""Dear Sir,

Please find attached the 3-month salesman-wise net sales report covering:
  {period_label}

Attachments:
  • HM_39_GI_salesman_wise_net_sales.xlsx
  • HM_39_HMBR_salesman_wise_net_sales.xlsx
  • HM_39_Zepto_salesman_wise_net_sales.xlsx

Columns per month: Gross Sales | Total Return | Net Sales

Best regards,
Automated Reporting System
"""

if generated_files:
    send_mail(
        subject=subject,
        bodyText=body_text,
        attachment=generated_files,
        recipient=recipients
    )
    print("✅ Email sent successfully.")
else:
    print("⚠️  No files generated — email not sent.")

print("\n🎉 HM_39 completed.")