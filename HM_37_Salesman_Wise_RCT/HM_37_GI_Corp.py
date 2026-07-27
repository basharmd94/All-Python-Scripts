# ======================================================
# 1. IMPORTS
# ======================================================
import os
import sys
import time
import random
import warnings
import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine, text, bindparam
from dotenv import load_dotenv

# ======================================================
# 2. ENVIRONMENT & PROJECT SETUP
# ======================================================
load_dotenv()

ZID = 100000
PROJECT_NAME = "GI Corporation"
print(f"Processing Project: {PROJECT_NAME} | ZID={ZID}")

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)

if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from project_config import DATABASE_URL
from mail import send_mail, get_email_recipients

engine = create_engine(
    DATABASE_URL,
    pool_pre_ping=True,
    pool_recycle=1800
)

warnings.filterwarnings("ignore")
pd.set_option("display.float_format", "{:.2f}".format)

# ======================================================
# 3. DATE CONFIGURATION
# ======================================================
# Use previous day by default
prev_date = (datetime.now() - pd.DateOffset(days=2)).strftime("%Y-%m-%d")
# prev_date = "2026-02-25"  # manual override if needed


# ======================================================
# 4. FETCH RCT DATA FROM DATABASE
# ======================================================
query = text("""
SELECT 
    glheader.xdate,
    glheader.xvoucher,
    gldetail.xsp,
    prmst.xname,
    gldetail.xsub,
    cacus.xshort,
    gldetail.xprime
FROM glheader
INNER JOIN gldetail
    ON glheader.xvoucher = gldetail.xvoucher
    AND glheader.zid = gldetail.zid
INNER JOIN prmst
    ON gldetail.xsp = prmst.xemp
    AND gldetail.zid = prmst.zid
INNER JOIN cacus
    ON gldetail.xsub = cacus.xcus
    AND gldetail.zid = cacus.zid
WHERE glheader.zid = :zid
AND glheader.xvoucher LIKE 'RCT-%'
AND glheader.xdate = :date
""")

params = {"zid": ZID, "date": prev_date}

df_rct = pd.read_sql_query(query, con=engine, params=params)

if df_rct.empty:
    sys.exit(f"No RCT data found for ZID {ZID} on {prev_date}")

print(f"Fetched {len(df_rct)} RCT records")


# ======================================================
# 5. FETCH LAST CUSTOMER ORDER
# ======================================================
subs = df_rct["xsub"].dropna().unique().tolist()

order_query = text("""
SELECT xcus AS xsub,
       xdornum AS last_order_num,
       xtotamt AS last_order_amt,
       xsp AS last_order_sp
FROM (
    SELECT xcus,
           xdornum,
           xtotamt,
           xsp,
           xdate,
           ROW_NUMBER() OVER (
               PARTITION BY xcus
               ORDER BY xdate DESC, xdornum DESC
           ) AS rn
    FROM opdor
    WHERE zid = :zid
    AND xcus IN :subs
) t
WHERE rn = 1
""").bindparams(bindparam("subs", expanding=True))

orders_last = pd.read_sql_query(
    order_query,
    con=engine,
    params={"zid": ZID, "subs": subs}
)

df_summary = df_rct.merge(orders_last, on="xsub", how="left")


# ======================================================
# 6. LOAD SALESMAN EMAIL LIST
# ======================================================
sp_email = pd.read_excel("gi_sp_mail.xlsx")
print (df_rct)
df_rct = (
    df_rct.merge(sp_email, on="xsp", how="left")
    .drop(columns=["xname_y"])
    .rename(columns={"xname_x": "xname"})
)


# ======================================================
# 7. SEND EMAIL TO SALESMEN
# ======================================================
given_date = pd.to_datetime(prev_date).strftime("%Y-%m-%d")
subject = f"HM_38 (--{PROJECT_NAME}--) Customer Due Receive Voucher | Date: {given_date}"

mail_df = df_rct.copy()

mail_df["xemail"] = mail_df["xemail"].astype(str).str.strip()

mail_df = mail_df[
    mail_df["xemail"].notna()
    & (mail_df["xemail"] != "")
    & (mail_df["xemail"].str.lower() != "nan")
]

sent_log = []
all_mail_bodies = []

for (xsp, xname, xemail), g in (
    mail_df.sort_values(["xvoucher", "xsub"])
    .groupby(["xsp", "xname", "xemail"], dropna=False)
):

    # Random delay to avoid mail server throttling
    time.sleep(random.uniform(2, 3))

    lines = [
        f"Dear {xsp} - {xname}",
        "",
        f"Customer Due Receive Voucher for {given_date}",
        ""
    ]

    for _, row in g.iterrows():

        recv_amt = abs(pd.to_numeric(row["xprime"], errors="coerce"))
        recv_amt = 0 if pd.isna(recv_amt) else recv_amt

        lines.append(
            f"{row['xvoucher']} | {row['xsub']} | {row['xshort']} | Receive Amount: {recv_amt:.2f}"
        )

    body_text = "\n".join(lines)

    all_mail_bodies.append(body_text)

    send_mail(
        subject=subject,
        bodyText=body_text,
        recipient=[xemail]
    )

    sent_log.append({
        "xsp": xsp,
        "xname": xname,
        "xemail": xemail,
        "rows_sent": len(g)
    })


# ======================================================
# 8. SEND RANDOM SAMPLE EMAIL TO ADMIN
# ======================================================
if all_mail_bodies:

    random_body = random.choice(all_mail_bodies)

    send_mail(
        subject=f"[Sample Copy] {subject}",
        bodyText=random_body,
        recipient=["ithmbrbd@gmail.com"]
    )


sent_log_df = pd.DataFrame(sent_log)


# ======================================================
# 9. GET MANAGEMENT EMAIL RECIPIENTS
# ======================================================
report_name = "HM_37_Salesman_Wise_RCT"

try:
    recipients = get_email_recipients(report_name)
    print(f"Management Recipients: {recipients}")
except Exception as e:
    print(f"Failed to fetch recipients: {e}")
    recipients = []


# ======================================================
# 10. GENERATE REPORT & SEND TO MANAGEMENT
# ======================================================
excel_file = f"HM_37_{PROJECT_NAME}_sp_rct_details.xlsx"

df_summary.to_excel(excel_file, index=False)

send_mail(
    subject=f"HM_37 (--{PROJECT_NAME}--) Salesman Wise RCT Details against DO | {prev_date}",
    bodyText="Please find the attached report.",
    attachment=[excel_file],
    recipient=recipients
)