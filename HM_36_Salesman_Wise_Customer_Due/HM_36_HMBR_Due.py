
import os
import sys
import numpy as np
import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine
from sqlalchemy import text
from dotenv import load_dotenv
import warnings
from collections import deque
from typing import Optional

# ======================================================
# 1. ENV + PROJECT SETUP
# ======================================================
load_dotenv()

try:
    ZID = 100001
except Exception:
    raise RuntimeError("ZID_GULSHAN_TRADING missing or invalid")

PROJECT_NAME = "GULSHAN TRADING"
print(f"?? Processing: {PROJECT_NAME} | ZID={ZID}")

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__)) if "__file__" in globals() else os.getcwd()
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
# 3. DATA EXTRACTION
# ======================================================
query = text("""
SELECT
    gd.zid,
    gd.xvoucher,
    gh.xdate,
    gd.xrow,
    EXTRACT(YEAR  FROM gh.xdate)::int  AS year,
    EXTRACT(MONTH FROM gh.xdate)::int  AS month,

    gd.xsub,
    cacus.xshort  AS customer_name,
    cacus.xcity,
    cacus.xstate,

    gd.xprime,
    COALESCE(gd.xsp, sp_source.inop_sp) AS xsp,
    prmst.xname   AS salesman_name

FROM gldetail gd

JOIN glheader gh
  ON gd.zid = gh.zid
 AND gd.xvoucher = gh.xvoucher

LEFT JOIN cacus
  ON gd.zid  = cacus.zid
 AND gd.xsub = cacus.xcus

LEFT JOIN (
    SELECT DISTINCT ON (zid, xvoucher) zid, xvoucher, xsp AS inop_sp
    FROM gldetail
    WHERE xaccusage != 'AR'
      AND xvoucher LIKE 'INOP%'
      AND xsp IS NOT NULL
      AND xsp != ''
    ORDER BY zid, xvoucher, xrow
) sp_source
  ON gd.zid = sp_source.zid
 AND gd.xvoucher = sp_source.xvoucher

LEFT JOIN prmst
  ON gd.zid  = prmst.zid
 AND COALESCE(gd.xsp, sp_source.inop_sp) = prmst.xemp

WHERE gd.zid = :zid
  AND gh.zid = :zid
  AND gd.xaccusage = 'AR'
  AND gd.xproj = :project

  AND (
        gd.xvoucher LIKE 'INOP%'
     OR gd.xvoucher LIKE 'RCT%'
     OR gd.xvoucher LIKE 'BRCT%'
     OR gd.xvoucher LIKE 'CRCT%'
     OR gd.xvoucher LIKE 'SRJV%'
     OR gd.xvoucher LIKE 'SRT%'
     OR gd.xvoucher LIKE 'JV%'
     OR gd.xvoucher LIKE 'IMSA%'
     OR gd.xvoucher LIKE 'STJV%'
     OR gd.xvoucher LIKE 'CPAY%'
     OR gd.xvoucher LIKE 'PAY%'
     OR gd.xvoucher LIKE 'CHQ%'
     OR gd.xvoucher LIKE 'ADJV%'
     OR gd.xvoucher LIKE 'TR%'
     OR gd.xvoucher LIKE 'BPAY%'
     OR gd.xvoucher LIKE 'BTJV%'
  )

ORDER BY
    gd.xsub,
    gh.xdate,
    gd.xrow,
    gd.xvoucher
""")


#"INOP";456655 Done
# "RCT";446067 Done 
# "SRJV";104301 Done
# "OB";15763 Done
# "SRT";11368 Done
# "JV";3999 Done
# "IMSA";3911 DONE
# "STJV";1949 Done
# "CPAY";1848 Done
# "CRCT";990 done
# "PAY";203 DONE
# "BRCT";170 Done
# "CHQ";54 Done
# "ADJV";37
# "TR";36
# "BPAY";33
# "BTJV";2

df = pd.read_sql_query(query, con=engine, params={"zid": ZID, "project" : PROJECT_NAME})

if df.empty:
    raise RuntimeError("? No AR customer data found")

# ======================================================
#  AUXILIARY DATA FETCHING Salesman And Customer
# ======================================================
def get_customer(zid):
    """
    Get customer information by ZID.
    """
    # Query the database for the customer with the given ZID
    query = f"SELECT xcus, xshort, xcity, xstate FROM cacus WHERE zid = '{zid}'"
    df = pd.read_sql(query, con = engine)

    return df
df_customer = get_customer(ZID)


def get_salesman(zid):
    """
    Get salesman information by ZID.
    """
    # Query the database for the salesman with the given ZID
    query = f"SELECT xemp, xname FROM prmst WHERE zid = '{zid}'"
    df = pd.read_sql(query, con = engine)

    return df
df_salesman = get_salesman(ZID)


# rename master columns
df_customer = df_customer.rename(columns={
    "xcus": "Customer Code",
    "xshort": "Customer Name"
})

df_salesman = df_salesman.rename(columns={
    "xemp": "Salesman Code",
    "xname": "Salesman Name"
})


# ======================================================
# 4. DATA PREPARATION
# ======================================================
def prep_customer_df_fillxsp_drop_ob_day_and_running(
    df: pd.DataFrame,
    customer_col: str = "xsub",
    date_col: str = "xdate",
    voucher_col: str = "xvoucher",
    amount_col: str = "xprime",
    salesman_col: str = "xsp",
    row_col: str = "xrow",
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """
    Returns:
      - cleaned dataframe with filled xsp, OB-day non-OB rows removed, and running balance per customer
      - diagnostics table of customers still missing xsp after fill
    """

    d = df.copy()

    # ---- Clean / types ----
    d[customer_col] = d[customer_col].astype(str)
    d[voucher_col] = d[voucher_col].astype(str).fillna("")
    d[date_col] = pd.to_datetime(d[date_col], errors="coerce")
    d[amount_col] = pd.to_numeric(d[amount_col], errors="coerce").fillna(0.0)

    # xrow should be numeric for sorting; if missing, fallback to stable row index
    if row_col in d.columns:
        d[row_col] = pd.to_numeric(d[row_col], errors="coerce")
        if d[row_col].isna().any():
            # fill NaNs with increasing numbers (still deterministic)
            d[row_col] = d[row_col].fillna(pd.Series(np.arange(len(d)), index=d.index))
    else:
        row_col = "_row_fallback"
        d[row_col] = np.arange(len(d))

    # Normalize xsp blanks -> NaN
    d[salesman_col] = d[salesman_col].replace(r"^\s*$", np.nan, regex=True)

    # ---- Determine voucher prefix and OB rows ----
    # Vectorized-ish prefix extraction
    d["vprefix"] = d[voucher_col].str.split("-", n=1).str[0]
    mask_no_dash = ~d[voucher_col].str.contains("-", na=False)
    d.loc[mask_no_dash, "vprefix"] = d.loc[mask_no_dash, voucher_col].str.extract(
        r"^([A-Za-z]+)", expand=False
    )
    d["vprefix"] = d["vprefix"].fillna("")

    is_ob = d["vprefix"].eq("OB")

    # ---- Latest OB date per customer ----
    ob_date = (
        d.loc[is_ob & d[date_col].notna(), [customer_col, date_col]]
         .groupby(customer_col, sort=False)[date_col]
         .max()
         .rename("latest_ob_date")
         .reset_index()
    )
    d = d.merge(ob_date, on=customer_col, how="left")

    # ---- Drop transactions on the same date as latest OB (but keep the OB row(s)) ----
    # Rule: if xdate == latest_ob_date AND NOT OB => drop
    drop_mask = (
        d["latest_ob_date"].notna()
        & d[date_col].notna()
        & (d[date_col] == d["latest_ob_date"])
        & (~is_ob)
    )
    dropped = int(drop_mask.sum())
    if dropped:
        print(f"[INFO] Dropped {dropped:,} non-OB rows that occur on the customer's latest OB date.")

    d = d.loc[~drop_mask].copy()

    # ---- Sort deterministically: customer, date, xrow, voucher ----
    d = d.sort_values([customer_col, date_col, row_col, voucher_col], kind="mergesort")

    # ---- Fill xsp per customer: beginning gaps => bfill, then carry forward => ffill ----
    d[salesman_col] = (
        d.groupby(customer_col, sort=False)[salesman_col]
         .transform(lambda s: s.bfill().ffill())
    )

    # ---- Diagnostics: customers still missing xsp anywhere ----
    missing_diag = (
        d.loc[d[salesman_col].isna(), [customer_col]]
         .drop_duplicates()
         .assign(missing_rows=lambda x: x[customer_col].map(d[d[salesman_col].isna()].groupby(customer_col).size()))
         .sort_values([ "missing_rows", customer_col], ascending=[False, True])
         .reset_index(drop=True)
    )

    # ---- Running balance per customer ----
    # This uses xprime directly. If your ledger sign convention is different, change here.
    d["running_balance"] = d.groupby(customer_col, sort=False)[amount_col].cumsum()

    # Optional cleanup
    d = d.drop(columns=["vprefix"], errors="ignore")

    return d, missing_diag


# Usage:
df_clean, missing_customers = prep_customer_df_fillxsp_drop_ob_day_and_running(df)


# ======================================================
# 5. REPORT GENERATION FUNCTIONS (LEDGER → CODES ONLY)
# ======================================================
def make_latest_sale_collection_report(
    df_clean: pd.DataFrame,
    customer_col: str = "xsub",
    customer_city_col: str = "xcity",
    customer_state_col: str = "xstate",
    salesman_col: str = "xsp",
    date_col: str = "xdate",
    voucher_col: str = "xvoucher",
    amount_col: str = "xprime",
    running_col: str = "running_balance",
    balance_tol: float = 100.0,
    show_collection_as_positive: bool = True,
) -> pd.DataFrame:

    d = df_clean.copy()

    # ---------------------------------------------------
    # Ensure correct dtypes
    # ---------------------------------------------------
    d[date_col] = pd.to_datetime(d[date_col], errors="coerce")
    d[amount_col] = pd.to_numeric(d[amount_col], errors="coerce").fillna(0.0)

    # ---------------------------------------------------
    # Voucher prefix (INOP-xxx or INOPxxx)
    # ---------------------------------------------------
    v = d[voucher_col].astype(str).fillna("")
    has_dash = v.str.contains("-", na=False)

    d["prefix"] = np.where(
        has_dash,
        v.str.split("-", n=1).str[0],
        v.str.extract(r"^([A-Za-z]+)", expand=False)
    )

    # ---------------------------------------------------
    # Sorting rule
    # ---------------------------------------------------
    sort_cols = [customer_col, date_col]
    sort_cols.append("xrow" if "xrow" in d.columns else voucher_col)

    # ---------------------------------------------------
    # Current Balance (ledger-based)
    # ---------------------------------------------------
    if running_col in d.columns:
        bal = (
            d.sort_values(sort_cols, kind="mergesort")
             .groupby(customer_col, as_index=False)[running_col]
             .last()
             .rename(columns={running_col: "Current Balance"})
        )
    else:
        bal = (
            d.groupby(customer_col, as_index=False)[amount_col]
             .sum()
             .rename(columns={amount_col: "Current Balance"})
        )

    # ---------------------------------------------------
    # Latest SALE (INOP)
    # ---------------------------------------------------
    sales = d[d["prefix"] == "INOP"].copy()

    last_sale = (
        sales.sort_values(sort_cols, kind="mergesort")
             .groupby(customer_col, as_index=False)
             .last()[[customer_col, date_col, amount_col, salesman_col]]
             .rename(columns={
                 date_col: "Sales Date",
                 amount_col: "Sale Amount",
                 salesman_col: "Salesman Code"
             })
    )

    # ---------------------------------------------------
    # Latest COLLECTION (negative amount)
    # ---------------------------------------------------
    col = d[d[amount_col] < 0].copy()

    last_col = (
        col.sort_values(sort_cols, kind="mergesort")
           .groupby(customer_col, as_index=False)
           .last()[[customer_col, date_col, amount_col]]
           .rename(columns={
               date_col: "Latest Collection Date",
               amount_col: "Latest Collection Amount"
           })
    )

    if show_collection_as_positive:
        last_col["Latest Collection Amount"] = (
            last_col["Latest Collection Amount"].abs()
        )

    # ---------------------------------------------------
    # Fallback salesman (for customers with no sales)
    # ---------------------------------------------------
    last_sp = (
        d.sort_values(sort_cols, kind="mergesort")
         .groupby(customer_col, as_index=False)[salesman_col]
         .last()
         .rename(columns={salesman_col: "_fallback_sp"})
    )

    # ---------------------------------------------------
    # Customer location (optional but code-safe)
    # ---------------------------------------------------
    cust_loc = (
        d[[customer_col, customer_city_col, customer_state_col]]
        .drop_duplicates(subset=[customer_col])
    )

    # ---------------------------------------------------
    # Merge all (codes only)
    # ---------------------------------------------------
    report = (
        bal
        .merge(last_sale, on=customer_col, how="left")
        .merge(last_col, on=customer_col, how="left")
        .merge(last_sp, on=customer_col, how="left")
        .merge(cust_loc, on=customer_col, how="left")
    )

    # Resolve salesman code
    report["Salesman Code"] = report["Salesman Code"].fillna(report["_fallback_sp"])
    report.drop(columns="_fallback_sp", inplace=True)

    # ---------------------------------------------------
    # Filter near-zero balances
    # ---------------------------------------------------
    report = report[report["Current Balance"].abs() >= balance_tol].copy()

    # ---------------------------------------------------
    # Formatting
    # ---------------------------------------------------
    for c in ["Sale Amount", "Latest Collection Amount", "Current Balance"]:
        if c in report.columns:
            report[c] = pd.to_numeric(report[c], errors="coerce").round(2)

    report = report.rename(columns={
        customer_col: "Customer Code",
        customer_city_col: "City",
        customer_state_col: "State",
    })

    # ---------------------------------------------------
    # Final column order
    # ---------------------------------------------------
    report = report[[
        "Salesman Code",
        "Customer Code",
        "City",
        "State",
        "Sales Date",
        "Sale Amount",
        "Latest Collection Date",
        "Latest Collection Amount",
        "Current Balance",
    ]].sort_values(
        ["Salesman Code", "Current Balance"],
        ascending=[True, False]
    ).reset_index(drop=True)

    return report

report_df = make_latest_sale_collection_report(df_clean)



def build_trickledown_balances_customer_credits(
    df_clean: pd.DataFrame,
    customer_col: str = "xsub",
    salesman_col: str = "xsp",
    date_col: str = "xdate",
    amount_col: str = "xprime",
    months_back: int = 4,                 # last 4 calendar months incl current month
    opening_label: str = "Opening balance",
    min_abs_balance_keep: float = None,   # optional filter on total row sum, e.g. 100.0
) -> pd.DataFrame:
    """
    Logic:
      1) Sales buckets: sum of positive xprime by (customer, salesman, month)
      2) Credits buckets: sum of negative xprime by (customer, month) ONLY
      3) FIFO trickle-down at customer level:
            total_credit = sum(credit_mag across all months)
            apply to earliest monthly customer sales totals first
            => remaining_customer_month_total
      4) Allocate remaining_customer_month_total to salesmen proportional to their sales share in that month.

    Output:
      rows: (xsp, xsub)
      columns: Opening balance + last N calendar months (incl current)
    """

    d = df_clean.copy()

    # --- clean types ---
    d[date_col] = pd.to_datetime(d[date_col], errors="coerce").dt.normalize()
    d[amount_col] = pd.to_numeric(d[amount_col], errors="coerce").fillna(0.0)
    d[customer_col] = d[customer_col].astype(str)
    d[salesman_col] = d[salesman_col].astype(str)

    d = d.loc[d[date_col].notna()].copy()

    # --- reporting window: last N calendar months incl current ---
    as_of = pd.Timestamp.today().normalize()
    current_period = as_of.to_period("M")

    window_periods = [current_period - (months_back - 1 - i) for i in range(months_back)]
    window_labels = [f"{p.year}_{p.month:02d}" for p in window_periods]
    window_set = set(window_periods)
    window_start = window_periods[0]

    # ignore any future-dated rows
    d = d.loc[d[date_col].dt.to_period("M") <= current_period].copy()

    d["ym"] = d[date_col].dt.to_period("M")

    # -------------------------
    # 1) Sales per (customer, salesman, month): positives only
    # -------------------------
    sales_sp = (
        d.loc[d[amount_col] > 0]
         .groupby([customer_col, salesman_col, "ym"], as_index=False)[amount_col]
         .sum()
         .rename(columns={amount_col: "sales_sp"})
    )

    # total sales per (customer, month) (sum across salesmen)
    sales_cus = (
        sales_sp.groupby([customer_col, "ym"], as_index=False)["sales_sp"]
                .sum()
                .rename(columns={"sales_sp": "sales_cus"})
    )

    # -------------------------
    # 2) Credits per (customer, month): negatives only (customer-level)
    # -------------------------
    credits = (
        d.loc[d[amount_col] < 0]
         .groupby([customer_col, "ym"], as_index=False)[amount_col]
         .sum()
         .rename(columns={amount_col: "credit_sum"})  # negative
    )
    credits["credit_mag"] = -credits["credit_sum"]  # positive magnitude

    # monthly customer table (sales + credits), make sure months exist where either exists
    cus_month = sales_cus.merge(
        credits[[customer_col, "ym", "credit_mag"]],
        on=[customer_col, "ym"],
        how="outer"
    ).fillna({"sales_cus": 0.0, "credit_mag": 0.0})

    # -------------------------
    # 3) FIFO trickle-down at customer level (over months)
    # -------------------------
    def _fifo_customer(g: pd.DataFrame) -> pd.DataFrame:
        g = g.sort_values("ym").copy()

        credit_left = float(g["credit_mag"].sum())
        rem = np.empty(len(g), dtype=float)

        sales_arr = g["sales_cus"].to_numpy(dtype=float)
        for i, sale in enumerate(sales_arr):
            if credit_left <= 0:
                rem[i] = sale
            else:
                if credit_left >= sale:
                    rem[i] = 0.0
                    credit_left -= sale
                else:
                    rem[i] = sale - credit_left
                    credit_left = 0.0

        g["rem_cus_month"] = rem
        return g[[customer_col, "ym", "sales_cus", "rem_cus_month"]]

    cus_month_rem = (
        cus_month.groupby(customer_col, sort=False, group_keys=False)
                 .apply(_fifo_customer)
    )

    # -------------------------
    # 4) Allocate remaining month balances to salesmen proportional to their sales within the month
    # -------------------------
    # Join remaining customer-month to salesman-month sales
    alloc = sales_sp.merge(
        cus_month_rem[[customer_col, "ym", "sales_cus", "rem_cus_month"]],
        on=[customer_col, "ym"],
        how="left"
    )

    # sales share per salesman-month: sales_sp / sales_cus
    # If sales_cus is 0 (shouldn't happen for rows in sales_sp, but safe), share=0
    alloc["share"] = np.where(
        alloc["sales_cus"] > 0,
        alloc["sales_sp"] / alloc["sales_cus"],
        0.0
    )

    # allocated remaining for salesman-month
    alloc["rem_sp_month"] = (alloc["rem_cus_month"].fillna(0.0) * alloc["share"]).astype(float)

    # -------------------------
    # Opening + window months, by (xsp, xsub)
    # -------------------------
    # Opening = sum(rem_sp_month) where month < window_start
    opening = (
        alloc.loc[alloc["ym"] < window_start]
             .groupby([salesman_col, customer_col], as_index=False)["rem_sp_month"]
             .sum()
             .rename(columns={"rem_sp_month": opening_label})
    )

    # Window months
    win = alloc.loc[alloc["ym"].isin(window_set)].copy()
    win["ym_label"] = win["ym"].apply(lambda p: f"{p.year}_{p.month:02d}")

    win_pivot = (
        win.pivot_table(
            index=[salesman_col, customer_col],
            columns="ym_label",
            values="rem_sp_month",
            aggfunc="sum",
            fill_value=0.0
        )
        .reset_index()
    )

    # Ensure all window columns exist
    for col in window_labels:
        if col not in win_pivot.columns:
            win_pivot[col] = 0.0

    report = win_pivot.merge(
        opening,
        on=[salesman_col, customer_col],
        how="left"
    )
    report[opening_label] = report[opening_label].fillna(0.0)

    ordered_cols = [salesman_col, customer_col, opening_label] + window_labels
    report = report[ordered_cols].copy()

    # Optional filter: drop small totals
    if min_abs_balance_keep is not None:
        total = report[[opening_label] + window_labels].sum(axis=1)
        report = report.loc[total.abs() >= float(min_abs_balance_keep)].copy()

    # Round
    for c in [opening_label] + window_labels:
        report[c] = pd.to_numeric(report[c], errors="coerce").fillna(0.0).round(2)

    return report


# Usage:
report_cc = build_trickledown_balances_customer_credits(df_clean, months_back=4, min_abs_balance_keep=100.0)

# merge names + city + area
report_cc_with_names = (
    report_cc
    .merge(
        df_customer[["Customer Code", "Customer Name", "xcity", "xstate"]],
        left_on="xsub",
        right_on="Customer Code",
        how="left"
    )
    .merge(
        df_salesman[["Salesman Code", "Salesman Name"]],
        left_on="xsp",
        right_on="Salesman Code",
        how="left"
    )
)

# drop duplicate join keys
report_cc_with_names = report_cc_with_names.drop(
    columns=["Customer Code", "Salesman Code"]
)

# dynamic month columns (everything except fixed cols)
fixed_cols = [
    "xsp",
    "Salesman Name",
    "xsub",
    "Customer Name",
    "xcity",
    "xstate",
    "Opening balance",
]

month_cols = [
    c for c in report_cc_with_names.columns
    if c not in fixed_cols
]

# final column order
report_cc_with_names = report_cc_with_names[
    fixed_cols + month_cols
]
report_cc_with_names.head()
# rename column xcity to City
report_cc_with_names = report_cc_with_names.rename(
    columns={
        "Salesman Name": "salesman_name",
        "Customer Name": "customer_name",
        "xcity": "city",
        "xstate": "area",
    }
)


# Project and zid variables for other businesses
# must save the excel of df_clean (means will update everytime) No need to send within the daily email unless someone asks for it.  -- done
# And missing customer df as well. 
# Send report_df as is, no changes, send within the email, give an approriate name for the report to avoid confusion
# report_cc must include salesman name, customer name, area and sum rows for total amount. Send this full report within the email as is
# consolidate report_CC salesman wise (group by sum of salesman and area )
# consolidate report_cc just salesman wise (group by sum of salesman)
# Make a report exactly like what Sohel sends within our whatapp from this report. 
# sales manager, sohel, admin, motiur, director

# Consolidated Report 1: Group by Salesman and Area
report_salesman_area = report_cc_with_names.groupby(['xsp', 'salesman_name', 'area']).sum(numeric_only=True).reset_index()

# Consolidated Report 2: Group by Salesman only
report_salesman = report_cc_with_names.groupby(['xsp', 'salesman_name']).sum(numeric_only=True).reset_index()

# add total_due column in report_cc_with_names at the last summing the all last 4 months column
def add_total_due_column(
    df: pd.DataFrame,
    opening_label: str = "Opening balance"
) -> pd.DataFrame:
    """
    Adds a `total_due` column by summing Opening Balance (if exists)
    and all dynamic YYYY_MM month columns.
    """

    d = df.copy()

    # Identify month columns dynamically: YYYY_MM
    month_cols = [
        c for c in d.columns
        if isinstance(c, str)
        and len(c) == 7
        and c[:4].isdigit()
        and c[4] == "_"
        and c[5:].isdigit()
    ]

    # Columns to sum
    sum_cols = []
    if opening_label in d.columns:
        sum_cols.append(opening_label)
    sum_cols.extend(month_cols)

    # Calculate total_due
    d["total_due"] = (
        d[sum_cols]
        .apply(pd.to_numeric, errors="coerce")
        .fillna(0.0)
        .sum(axis=1)
        .round(2)
    )

    return d


report_cc_with_names = add_total_due_column(report_cc_with_names)

# group by salesman, area, and city
def group_by_salesman_area_city(
    df: pd.DataFrame,
    salesman_cols=("xsp", "salesman_name"),
    area_col="area",
    city_col="city",
    opening_label="Opening balance",
    total_due_col="total_due",
) -> pd.DataFrame:
    """
    Groups report_cc_with_names by Salesman + Area + City
    and sums Opening balance, month columns, and total_due dynamically.
    """

    d = df.copy()

    # Detect dynamic month columns (YYYY_MM)
    month_cols = [
        c for c in d.columns
        if isinstance(c, str)
        and len(c) == 7
        and c[:4].isdigit()
        and c[4] == "_"
        and c[5:].isdigit()
    ]

    # Numeric columns to aggregate
    sum_cols = []
    if opening_label in d.columns:
        sum_cols.append(opening_label)
    sum_cols.extend(month_cols)
    if total_due_col in d.columns:
        sum_cols.append(total_due_col)

    # Ensure numeric
    for c in sum_cols:
        d[c] = pd.to_numeric(d[c], errors="coerce").fillna(0.0)

    # Group
    grouped = (
        d.groupby(
            list(salesman_cols) + [area_col, city_col],
            dropna=False,
            as_index=False
        )[sum_cols]
        .sum()
    )

    # Round for presentation
    grouped[sum_cols] = grouped[sum_cols].round(2)

    # Sort nicely
    grouped = grouped.sort_values(
        [salesman_cols[1], area_col, city_col],
        kind="mergesort"
    ).reset_index(drop=True)

    return grouped


report_salesman_area_city = group_by_salesman_area_city(
    report_cc_with_names
)

def month_label(col):
    y, m = col.split("_")
    return pd.to_datetime(f"{y}-{m}-01").strftime("%b-%Y")


def build_main_due_report_grouped(report_salesman_area_city):
    # Copy detail
    d = report_salesman_area_city.copy()

    # -------------------------
    # Market mapping (Retail / District)
    # -------------------------
    d["Market"] = np.where(
        d["area"].str.contains("retail", case=False, na=False),
        "Retail",
        "District"
    )

    # -------------------------
    # Detect month columns dynamically
    # -------------------------
    month_cols = sorted([
        c for c in d.columns
        if isinstance(c, str)
        and len(c) == 7
        and c[:4].isdigit()
        and c[4] == "_"
    ])

    month_rename = {c: month_label(c) for c in month_cols}
    d = d.rename(columns=month_rename)
    readable_months = list(month_rename.values())

    # -------------------------
    # Rename other columns
    # -------------------------
    d = d.rename(columns={
        "xsp": "Salesman ID",
        "salesman_name": "Salesman Name",
        "Opening balance": "Opening Balance",
        "total_due": "Total Due"
    })

    # Keep only columns we care about
    detail_cols = ["Salesman ID", "Salesman Name", "Market", "Opening Balance"] + readable_months + ["Total Due"]
    d = d[detail_cols]

    # Ensure numeric
    for c in ["Opening Balance"] + readable_months + ["Total Due"]:
        d[c] = pd.to_numeric(d[c], errors="coerce").fillna(0.0)

    # -------------------------
    # GROUP BY Salesman + Market to sum all rows
    # -------------------------
    grouped = d.groupby(["Salesman ID", "Salesman Name", "Market"], as_index=False)[
        ["Opening Balance"] + readable_months + ["Total Due"]
    ].sum()

    # -------------------------
    # Market summary rows
    # -------------------------
    market_summary = grouped.groupby("Market", as_index=False)[
        ["Opening Balance"] + readable_months + ["Total Due"]
    ].sum()

    market_summary["Salesman ID"] = ""
    market_summary["Salesman Name"] = ""
    market_summary["Market"] = market_summary["Market"].replace({
        "Retail": "Retail Due",
        "District": "District Due"
    })

    # -------------------------
    # Grand total row
    # -------------------------
    grand_total = pd.DataFrame([{
        "Salesman ID": "",
        "Salesman Name": "Grand Total",
        "Market": "",
        **{c: grouped[c].sum() for c in ["Opening Balance"] + readable_months},
        "Total Due": grouped["Total Due"].sum()
    }])

    # Ensure column order
    grand_total = grand_total[detail_cols]

    # -------------------------
    # Final report: grouped + market summary + grand total
    # -------------------------
    final_report = pd.concat([grouped, market_summary, grand_total], ignore_index=True)

    return final_report


# ==========================================================
# 8. BUILD REPORTS
# ==========================================================

main_due_report = build_main_due_report_grouped(report_salesman_area_city)



# ==========================================================
# 8.1. add customer and salesman name in report df and drop xcity and xstate
# ==========================================================

report_df = pd.merge(report_df, df_customer, on="Customer Code", how="left")
report_df = pd.merge(report_df, df_salesman, on="Salesman Code", how="left")
report_df.head()

# Step 1: Reorder columns
cols = list(report_df.columns)

# Move 'Salesman Name' after 'Salesman Code'
cols.remove('Salesman Name')
cols.insert(cols.index('Salesman Code') + 1, 'Salesman Name')

# Move 'Customer Name' after 'Customer Code'
cols.remove('Customer Name')
cols.insert(cols.index('Customer Code') + 1, 'Customer Name')

# Apply the new column order
report_df = report_df[cols]

# Step 2: Drop xcity and xstate
report_df = report_df.drop(['xcity', 'xstate'], axis=1)

# ==========================================================
# 8.. get missing customers which is exist in report_df but not in report_cc_with_names
# ==========================================================

# customers present in report_cc_with_names
existing_customers = report_cc_with_names["xsub"].unique()

missing_customers_df = report_df[
    ~report_df.set_index(["Customer Code", "Salesman Code"]).index.isin(
        report_cc_with_names.set_index(["xsub", "xsp"]).index
    )
].reset_index(drop=True)


# ==========================================================
# 9. EXPORT & EMAIL
# ==========================================================

# export to excel
main_due_report.to_excel("HM_36_HMBR_main_due_report.xlsx", index=False)
df_clean.to_excel("HM_36_HMBR_df_clean.xlsx", index=False)
report_df.to_excel("HM_36_HMBR_report_df.xlsx", index=False)
report_cc_with_names.to_excel("HM_36_HMBR_report_cc_with_names.xlsx", index=False)
missing_customers_df.to_excel("HM_36_HMBR_missing_customers.xlsx", index=False)

# sent mail
from mail import send_mail, get_email_recipients

report_df_sum = report_df['Current Balance'].sum()
report_cc_with_names_sum = report_cc_with_names['total_due'].sum()

# add body text of report_df_sum and report_cc_with_names_sum
#     subject=f"HM_36_HMBR Salesman Wise Customer Due",
bodyText=f"Please find the attached report for period .\n report_df: {report_df_sum:.2f}\n\n Total report_cc: {report_cc_with_names_sum:.2f}\n Total main Due {report_cc_with_names_sum:.2f}"



try:
    # Extract report name from filename
    report_name = 'HM_36_Salesman_Due'
    # recipients = ['ithmbrbd@gmail.com', 'asaddat87@gmail.com']
    recipients = get_email_recipients(report_name)
    print(f"ðŸ“¬ Recipients: {recipients}")
except Exception as e:
    print(f"âš ï¸ Failed to fetch recipients: {e}")



# Optional: send email
send_mail(
    subject=f"HM_36_HMBR Salesman Wise Customer Due",
    bodyText=bodyText,
    attachment=['HM_36_HMBR_main_due_report.xlsx', 'HM_36_HMBR_report_df.xlsx', 'HM_36_HMBR_report_cc_with_names.xlsx', 'HM_36_HMBR_missing_customers.xlsx'],
    recipient=recipients
)









