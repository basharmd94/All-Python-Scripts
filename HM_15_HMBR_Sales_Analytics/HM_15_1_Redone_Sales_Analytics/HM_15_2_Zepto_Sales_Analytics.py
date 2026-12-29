"""
📊 H_15_2_Zepto_Sales_Analytics.py – Monthly Sales Analytics for Zepto Chemicals

🚀 PURPOSE:
    - Replicate legacy Zepto sales report with original logic
    - Generate pivot tables: salesman, area, customer, item
    - Highlight top/bottom performers
    - Export to two Excel files
    - Send HTML email with vertical summary

📁 OUTPUT:
    - H_15_2_Zepto_Sales_Information.xlsx
    - H_15_2_Zepto_Sales_Ratios.xlsx
    - Email with HTML summary (SL No., vertical layout)

📬 EMAIL:
    - Recipients: get_email_recipients("H_15_2_Zepto_Sales_Analytics")
    - Fallback: ithmbrbd@gmail.com, zepto.sales1@gmail.com
"""

import os
import sys
import pandas as pd
import numpy as np
from datetime import datetime
from sqlalchemy import create_engine, text
from dotenv import load_dotenv


# === 1. Load Environment Variables from .env ===
load_dotenv()

try:
    ZID = int(os.environ["ZID_ZEPTO_CHEMICALS"])
except KeyError:
    raise RuntimeError("❌ ZID_ZEPTO_CHEMICALS not found in .env")

print(f"🏢 Processing for ZID={ZID} (Zepto Chemicals)")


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
thisYear = datetime.now().year
thisMonth = datetime.now().month
thisDay = datetime.now().day
thisDayName = datetime.now().strftime("%A")

# Adjust month logic
if (thisDay == 2 and thisDayName == 'Saturday') or thisDay == 1:
    analysis_month = thisMonth - 1 if thisMonth != 1 else 12
else:
    analysis_month = thisMonth

print(f"📅 Analysis Month: {analysis_month}")


# === 7. Fetch Master Data (Single Engine) ===
def create_prmst(zid):
    return pd.read_sql("SELECT xemp, xname FROM prmst WHERE zid = %(zid)s", engine, params={'zid': zid})

def create_cacus(zid):
    return pd.read_sql("SELECT zid, xcus, xshort, xadd2, xcity FROM cacus WHERE zid = %(zid)s", engine, params={'zid': zid})

def create_caitem(zid):
    return pd.read_sql("SELECT zid, xitem, xdesc, xgitem, xstdprice, xsrate FROM caitem WHERE zid = %(zid)s", engine, params={'zid': zid})

def create_opord(zid):
    return pd.read_sql("SELECT xordernum, xdate, xcus, xdiv, xsp, xtotamt FROM opord WHERE zid = %(zid)s", engine, params={'zid': zid})

def create_opodt(zid):
    return pd.read_sql("SELECT zid, xordernum, xitem, xqtydel, xrate, xdisc, xdiscf, xlineamt, xdtwotax, xdtdisc, xdtcomm FROM opodt WHERE zid = %(zid)s", engine, params={'zid': zid})

def create_opcrn(zid):
    return pd.read_sql("SELECT xcrnnum, xdate, xcus, xdisc, xdiscf, xglref, xordernum, xemp FROM opcrn WHERE zid = %(zid)s", engine, params={'zid': zid})

def create_opcdt(zid):
    return pd.read_sql("SELECT zid, xcrnnum, xitem, xqty, xdornum, xrate, xlineamt FROM opcdt WHERE zid = %(zid)s", engine, params={'zid': zid})

def create_rectreturn(zid):
    df_trn = pd.read_sql("""
        SELECT zid, ximtmptrn, xdate, xyear, xper, xcus, xemp, xarea, xtrnimf
        FROM imtemptrn
        WHERE xstatustrn = '5-Confirmed' AND zid = %(zid)s
    """, engine, params={'zid': zid})
    df_dtl = pd.read_sql("SELECT ximtmptrn, xitem, xqtyord, xrate, xlineamt FROM imtemptdt WHERE zid = %(zid)s", engine, params={'zid': zid})
    df = pd.merge(df_dtl, df_trn, on='ximtmptrn', how='left')
    df = df[df['xtrnimf'] == 'RECT']
    df = df[df['xyear'] == thisYear]
    return df

def create_collection(zid, year, month):
    """Total customer collections for one ZID/year/month — same GL logic as
    the Streamlit app's mv_collection_vouchers (gldetail/glheader/glmst,
    RCT-/CRCT/STJV/BRCT/JV--/ADJV vouchers on AR-usage accounts).
    SIGN: value = -SUM(xprime) — AR is credited (xprime negative) when a
    customer pays, so negating gives a positive value for a genuine
    collection. Do NOT use ABS() — that would also flip debit-correction
    vouchers (JV--/STJV/ADJV with net-positive xprime) into positive
    "collections", overstating the total."""
    query = """
        SELECT -SUM(gd.xprime) AS value
        FROM gldetail gd
        JOIN glheader gh ON gd.xvoucher = gh.xvoucher AND gd.zid = gh.zid
        JOIN glmst    gm ON gd.xacc     = gm.xacc     AND gd.zid = gm.zid
        WHERE gm.xaccusage = 'AR'
          AND gd.zid = %(zid)s
          AND gh.xyear::int = %(year)s
          AND gh.xper::int = %(month)s
          AND (
                gd.xvoucher LIKE 'RCT-%%'
             OR gd.xvoucher LIKE 'CRCT%%'
             OR gd.xvoucher LIKE 'STJV%%'
             OR gd.xvoucher LIKE 'BRCT%%'
             OR gd.xvoucher LIKE 'JV--%%'
             OR gd.xvoucher LIKE 'ADJV%%'
          )
    """
    result = pd.read_sql(query, engine, params={'zid': zid, 'year': year, 'month': month})
    val = result['value'].iloc[0]
    return val if pd.notna(val) else 0

def create_streamlit_sales(zid, year, month):
    """Total Sales this Month, computed EXACTLY as the Streamlit app's
    Overall Sales Analysis page does (core/queries.py::get_sales_data,
    backed by the mv_sales_line_items materialized view). final_sales =
    altsales - proddiscount (opddt.xdtwotax - opddt.xdtdisc), scoped by the
    SALE's own date only — independent of any return matching.

    Queried directly against mv_sales_line_items itself, not re-derived
    from this script's own df_main pipeline above/below. This matters
    especially here: this file's own sales come from opord/opodt (Zepto's
    legacy order tables), but mv_sales_line_items — and therefore
    Streamlit's own number for Zepto too — is built from opdor/opddt
    uniformly across every ZID, a genuinely different table pair with a
    confirmed-different header total for the same order (see this
    session's earlier opdor-vs-opord reconciliation). Querying the MV
    directly means this always matches Streamlit's number by construction,
    not by parallel logic that could silently drift from it."""
    query = """
        SELECT COALESCE(SUM(altsales - proddiscount), 0) AS final_sales
        FROM mv_sales_line_items
        WHERE zid = %(zid)s AND year = %(year)s AND month = %(month)s
    """
    result = pd.read_sql(query, engine, params={'zid': zid, 'year': year, 'month': month})
    val = result['final_sales'].iloc[0]
    return val if pd.notna(val) else 0

def create_streamlit_returns(zid, year, month):
    """Total Returns this Month, computed EXACTLY as the Streamlit app's
    Overall Sales Analysis page does (core/queries.py::get_return_data) —
    credit-note returns (opcdt/opcrn) UNION ALL mobile-app/RECT returns
    (imtemptdt/imtemptrn), each scoped by the RETURN's own date, not the
    original sale's month. No return type is left out here, unlike this
    file's own df_main return-matching further below (which only counts a
    return when it matches an (xordernum,xitem) sale line in this period,
    and nets it against the SALE's month rather than the return's own).

    Includes the same INNER JOINs to prmst/cacus/caitem that
    get_return_data() itself uses to attach salesman/customer/item names —
    kept here even though this function doesn't need those names, because
    Streamlit's real query silently drops any return line whose
    salesperson/customer/item code doesn't resolve in those master tables,
    and matching that behavior (not just the SQL shape) is the point."""
    query = """
        WITH ret AS (
            SELECT opcdt.zid, opcrn.xdate AS date, opcrn.xcus AS cusid, opcrn.xemp AS sp_id,
                   opcdt.xitem AS itemcode, opcdt.xlineamt AS treturnamt
            FROM opcdt
            LEFT JOIN opcrn ON opcrn.xcrnnum = opcdt.xcrnnum AND opcrn.zid = opcdt.zid
            WHERE opcdt.zid = %(zid)s

            UNION ALL

            SELECT imtemptdt.zid, imtemptrn.xdate AS date, imtemptrn.xcus AS cusid, imtemptrn.xemp AS sp_id,
                   imtemptdt.xitem AS itemcode, imtemptdt.xlineamt AS treturnamt
            FROM imtemptdt
            LEFT JOIN imtemptrn ON imtemptrn.ximtmptrn = imtemptdt.ximtmptrn AND imtemptrn.zid = imtemptdt.zid
            WHERE imtemptdt.zid = %(zid)s
        )
        SELECT COALESCE(SUM(ret.treturnamt), 0) AS total_returns
        FROM ret
        JOIN prmst  p  ON ret.sp_id    = p.xemp  AND ret.zid = p.zid
        JOIN cacus  c  ON ret.cusid    = c.xcus   AND ret.zid = c.zid
        JOIN caitem ci ON ret.itemcode = ci.xitem AND ret.zid = ci.zid
        WHERE EXTRACT(YEAR FROM ret.date) = %(year)s AND EXTRACT(MONTH FROM ret.date) = %(month)s
    """
    result = pd.read_sql(query, engine, params={'zid': zid, 'year': year, 'month': month})
    val = result['total_returns'].iloc[0]
    return val if pd.notna(val) else 0


def create_sales_lines_for_year(zid, year):
    """Line-level sale rows for the WHOLE year, sourced from
    mv_sales_line_items — the exact same rows create_streamlit_sales sums,
    just not pre-aggregated, so the Net_Sales_*/Net_Units_* pivots below can
    be grouped by salesman/area/customer/item and still reconcile exactly to
    the headline Total/Net Sales this Month figures above (same source, same
    rows, just re-grouped). NOTE: unlike this file's own Step 8 sale-side
    pull (opord/opodt — Zepto's own legacy order tables, kept below for
    order/customer counts), mv_sales_line_items builds Zepto's rows from
    opdor/opddt uniformly like every other ZID, matching how
    create_streamlit_sales already works for Zepto. Pulled once per year and
    sliced by month in Python below, not re-queried per sheet."""
    query = """
        SELECT date, year, month, spid, spname, cusid, cusname, area,
               itemcode, itemname, quantity,
               (altsales - proddiscount) AS final_sales_amt
        FROM mv_sales_line_items
        WHERE zid = %(zid)s AND year = %(year)s
    """
    return pd.read_sql(query, engine, params={'zid': zid, 'year': year})


def create_returns_lines_for_year(zid, year):
    """Line-level return rows for the WHOLE year — the exact same population
    and joins as create_streamlit_returns (opcdt/opcrn UNION imtemptdt/
    imtemptrn, each INNER JOINed to prmst/cacus/caitem so an unresolvable
    salesman/customer/item is dropped exactly like the headline figure
    already drops it), just not pre-aggregated, with the dimension columns
    kept for grouping.

    Area comes from cacus.xcity, not opdor.xdiv — a credit note (opcrn) or
    mobile-app return (imtemptrn) carries no order-territory field of its
    own to match against the sales side's xdiv, so cacus.xcity (Streamlit's
    own area concept everywhere else in this app, see CLAUDE.md's Customer
    Columns table) is the only area concept both sides of the net can
    share."""
    query = """
        WITH ret AS (
            SELECT opcdt.zid, opcrn.xdate AS date, opcrn.xcus AS cusid, opcrn.xemp AS sp_id,
                   opcdt.xitem AS itemcode, opcdt.xqty AS returnqty, opcdt.xlineamt AS treturnamt
            FROM opcdt
            LEFT JOIN opcrn ON opcrn.xcrnnum = opcdt.xcrnnum AND opcrn.zid = opcdt.zid
            WHERE opcdt.zid = %(zid)s

            UNION ALL

            SELECT imtemptdt.zid, imtemptrn.xdate AS date, imtemptrn.xcus AS cusid, imtemptrn.xemp AS sp_id,
                   imtemptdt.xitem AS itemcode, imtemptdt.xqtyord AS returnqty, imtemptdt.xlineamt AS treturnamt
            FROM imtemptdt
            LEFT JOIN imtemptrn ON imtemptrn.ximtmptrn = imtemptdt.ximtmptrn AND imtemptrn.zid = imtemptdt.zid
            WHERE imtemptdt.zid = %(zid)s
        )
        SELECT ret.date, EXTRACT(YEAR FROM ret.date)::int AS year, EXTRACT(MONTH FROM ret.date)::int AS month,
               ret.sp_id AS spid, p.xname AS spname, ret.cusid, c.xshort AS cusname, c.xcity AS area,
               ret.itemcode, ci.xdesc AS itemname, ret.returnqty, ret.treturnamt
        FROM ret
        JOIN prmst  p  ON ret.sp_id    = p.xemp  AND ret.zid = p.zid
        JOIN cacus  c  ON ret.cusid    = c.xcus   AND ret.zid = c.zid
        JOIN caitem ci ON ret.itemcode = ci.xitem AND ret.zid = ci.zid
        WHERE ret.zid = %(zid)s AND EXTRACT(YEAR FROM ret.date) = %(year)s
    """
    return pd.read_sql(query, engine, params={'zid': zid, 'year': year})


def net_by(df_sales, df_returns, keys, sales_col, returns_col):
    """Sales grouped by `keys` minus Returns grouped by `keys`, each side
    aggregated independently before subtracting (not a row-level join) —
    this is how Streamlit itself relates sales to returns (two separate
    totals, never matched to a specific original order line), and it's what
    makes every Net_Sales_*/Net_Units_* breakdown below sum back exactly to
    the headline Net Sales/Total Units figures regardless of which
    dimension it's grouped by."""
    s = df_sales.groupby(keys)[sales_col].sum()
    r = df_returns.groupby(keys)[returns_col].sum() if not df_returns.empty else pd.Series(dtype=float)
    return s.subtract(r, fill_value=0)


# === 8. Build Main Dataset ===
df_prmst = create_prmst(ZID)
df_cacus = create_cacus(ZID)
df_caitem = create_caitem(ZID)
df_opord = create_opord(ZID)
df_opodt = create_opodt(ZID)
df_opcrn = create_opcrn(ZID)
df_opcdt = create_opcdt(ZID)

df_main_sale = pd.merge(df_opodt, df_opord, on='xordernum', how='left')
df_main_return = pd.merge(df_opcdt, df_opcrn, on='xcrnnum', how='left')
df_main_return = df_main_return.rename(columns={
    'zid': 'zidreturn', 'xrate': 'xratereturn', 'xlineamt': 'xlineamtreturn',
    'xdisc': 'xdiscreturn', 'xdiscf': 'xdiscfreturn', 'xcus': 'xcusreturn',
    'xdate': 'xdatereturn', 'xqty': 'xqtyreturn'
})
df_main = pd.merge(df_main_sale, df_main_return, on=['xordernum', 'xitem'], how='left')
df_main = pd.merge(df_main, df_cacus, on='xcus', how='left')
df_main = pd.merge(df_main, df_caitem, on='xitem', how='left')
df_main = pd.merge(df_main, df_prmst.rename(columns={'xemp': 'xsp'}), on='xsp', how='left')
df_main = df_main.fillna(0)
df_main['xfinallineamt'] = df_main['xlineamt'] - df_main['xlineamtreturn']
df_main['xfinalqtydel'] = df_main['xqtydel'] - df_main['xqtyreturn']  # Note: xqtydel from opodt
df_main['xfinalrate'] = df_main['xfinallineamt'] / df_main['xfinalqtydel'].replace(0, 1)
df_main = df_main.drop(['zid_x', 'zid_y'], axis=1, errors='ignore')
df_main['xdate'] = pd.to_datetime(df_main['xdate'])
df_main['Year'] = df_main['xdate'].dt.year
df_main['Month'] = df_main['xdate'].dt.month
df_main = df_main[df_main['Year'] == thisYear]

# Streamlit-consistent sales/returns lines for the Net_Sales_*/Net_Units_*
# pivots and Highest/Lowest Gross Sales/Unit Sold metrics below — separate
# from df_main above, which stays on its own original xordernum+xitem
# return-matching logic (opord/opodt) and from here on is used ONLY for
# order/customer counts (Orders_*/Customers_* sheets, Total Number of
# Orders/Customers), since those are plain counts of what happened and were
# never a gross-vs-net question in the first place.
df_sales_year = create_sales_lines_for_year(ZID, thisYear)
df_returns_year = create_returns_lines_for_year(ZID, thisYear)
df_sales_month = df_sales_year[df_sales_year['month'] == analysis_month]
df_returns_month = df_returns_year[df_returns_year['month'] == analysis_month]


# === 9. Generate Reports (Net of returns, Streamlit-consistent) ===
# All 5 tables below are Sales qty minus Returns qty via net_by(), each side
# scoped by its OWN date — not netted back onto the sale's original month
# the way df_main's own xfinalqtydel used to. See the note above this step.

# Salesman-wise product sales (YTD)
df_salesman_product = net_by(
    df_sales_year, df_returns_year, ['spid', 'spname', 'itemcode', 'itemname'], 'quantity', 'returnqty'
).reset_index(name='netqty')
df_salesman_product = df_salesman_product[df_salesman_product['spname'].astype(str).str.strip() != '']
df_salesman_product['Salesman Label'] = df_salesman_product['spid'] + ':-' + df_salesman_product['spname']
df_salesman_product['itemdesc'] = df_salesman_product['itemcode'] + ':-' + df_salesman_product['itemname']
df_salesman_product = df_salesman_product.pivot(index='Salesman Label', columns='itemdesc', values='netqty').fillna(0)
df_salesman_product = df_salesman_product.reset_index().rename_axis(None, axis=1)
df_salesman_product = df_salesman_product.rename(columns={'Salesman Label': 'Salesman Name'})
df_salesman_product.loc['sum'] = df_salesman_product.sum(numeric_only=True)
df_salesman_product = df_salesman_product.fillna(0)
df_salesman_product.loc['sum', 'Salesman Name'] = 'Total'

# This month product sales
df_salesman_product_month = net_by(
    df_sales_month, df_returns_month, ['spid', 'spname', 'itemcode', 'itemname'], 'quantity', 'returnqty'
).reset_index(name='netqty')
df_salesman_product_month = df_salesman_product_month[df_salesman_product_month['spname'].astype(str).str.strip() != '']
df_salesman_product_month['Salesman Label'] = df_salesman_product_month['spid'] + ':-' + df_salesman_product_month['spname']
df_salesman_product_month['itemdesc'] = df_salesman_product_month['itemcode'] + ':-' + df_salesman_product_month['itemname']
df_salesman_product_month = df_salesman_product_month.pivot(index='Salesman Label', columns='itemdesc', values='netqty').fillna(0)
df_salesman_product_month = df_salesman_product_month.reset_index().rename_axis(None, axis=1)
df_salesman_product_month = df_salesman_product_month.rename(columns={'Salesman Label': 'Salesman Name'})
df_salesman_product_month.loc['sum'] = df_salesman_product_month.sum(numeric_only=True)
df_salesman_product_month = df_salesman_product_month.fillna(0)
df_salesman_product_month.loc['sum', 'Salesman Name'] = 'Total'

# Date-wise product sales (YTD) — a return now lands on its OWN date,
# instead of being folded back into the original sale's date.
df_datewise_product = net_by(
    df_sales_year, df_returns_year, ['date', 'itemcode', 'itemname'], 'quantity', 'returnqty'
).reset_index(name='netqty')
df_datewise_product['itemdesc'] = df_datewise_product['itemcode'] + df_datewise_product['itemname']
df_datewise_product = df_datewise_product.pivot(index='date', columns='itemdesc', values='netqty').fillna(0)
df_datewise_product = df_datewise_product.reset_index().rename_axis(None, axis=1)

# Area-wise product sales (YTD) — Area = cacus.xcity now, not opdor.xdiv;
# see create_returns_lines_for_year's docstring for why.
df_areawise_product = net_by(
    df_sales_year, df_returns_year, ['area', 'itemcode', 'itemname'], 'quantity', 'returnqty'
).reset_index(name='netqty')
df_areawise_product['itemdesc'] = df_areawise_product['itemcode'] + ':-' + df_areawise_product['itemname']
df_areawise_product = df_areawise_product.pivot(index='area', columns='itemdesc', values='netqty').fillna(0)
df_areawise_product = df_areawise_product.reset_index().rename_axis(None, axis=1)
df_areawise_product = df_areawise_product.rename(columns={'area': 'Area'})
df_areawise_product.loc['sum'] = df_areawise_product.sum(numeric_only=True)
df_areawise_product = df_areawise_product.fillna(0)
df_areawise_product.loc['sum', 'Area'] = 'Total'

# Customer per Area product sales (YTD)
df_customer_area_product = net_by(
    df_sales_year, df_returns_year, ['area', 'cusid', 'cusname', 'itemcode', 'itemname'], 'quantity', 'returnqty'
).reset_index(name='netqty')
df_customer_area_product = pd.pivot_table(
    df_customer_area_product,
    index=['area', 'cusid', 'cusname'],
    columns=['itemcode', 'itemname'],
    values='netqty',
    aggfunc='sum'
).fillna(0)


# === 10. Summary Metrics (Your Logic) ===
infoDictMonthly = {}
df_month = df_main[df_main['Month'] == analysis_month]

# Net Sales (Streamlit-consistent — see net_by() above)
gs = net_by(df_sales_month, df_returns_month, ['spid', 'spname'], 'final_sales_amt', 'treturnamt')
infoDictMonthly['Salesman with Highest Gross Sales'] = list(gs.idxmax()) + [gs.max()]
infoDictMonthly['Salesman with Lowest Gross Sales'] = list(gs.idxmin()) + [gs.min()]

ga = net_by(df_sales_month, df_returns_month, ['area'], 'final_sales_amt', 'treturnamt')
infoDictMonthly['Area with Highest Gross Sales'] = [ga.idxmax(), ga.max()]
infoDictMonthly['Area with Lowest Gross Sales'] = [ga.idxmin(), ga.min()]

gc = net_by(df_sales_month, df_returns_month, ['cusid', 'cusname', 'area'], 'final_sales_amt', 'treturnamt')
infoDictMonthly['Customer with Highest Gross Sales'] = list(gc.idxmax()) + [gc.max()]
infoDictMonthly['Customer with Lowest Gross Sales'] = list(gc.idxmin()) + [gc.min()]

gi = net_by(df_sales_month, df_returns_month, ['itemcode', 'itemname'], 'final_sales_amt', 'treturnamt')
infoDictMonthly['Item with Highest Gross Sales'] = list(gi.idxmax()) + [gi.max()]
infoDictMonthly['Item with Lowest Gross Sales'] = list(gi.idxmin()) + [gi.min()]

# Net Units (Streamlit-consistent)
uss = net_by(df_sales_month, df_returns_month, ['spid', 'spname'], 'quantity', 'returnqty')
infoDictMonthly['Salesman with Highest Unit Sold'] = list(uss.idxmax()) + [uss.max()]
infoDictMonthly['Salesman with Lowest Unit Sold'] = list(uss.idxmin()) + [uss.min()]

usa = net_by(df_sales_month, df_returns_month, ['area'], 'quantity', 'returnqty')
infoDictMonthly['Area with Highest Unit Sold'] = [usa.idxmax(), usa.max()]
infoDictMonthly['Area with Lowest Unit Sold'] = [usa.idxmin(), usa.min()]

usc = net_by(df_sales_month, df_returns_month, ['cusid', 'cusname', 'area'], 'quantity', 'returnqty')
infoDictMonthly['Customer who bought Highest Units'] = list(usc.idxmax()) + [usc.max()]
infoDictMonthly['Customer who bought Lowest Units'] = list(usc.idxmin()) + [usc.min()]

usi = net_by(df_sales_month, df_returns_month, ['itemcode', 'itemname'], 'quantity', 'returnqty')
infoDictMonthly['Item which had the Highest Units Sold'] = list(usi.idxmax()) + [usi.max()]
infoDictMonthly['Item which had the Lowest Units Sold'] = list(usi.idxmin()) + [usi.min()]

# Orders
ocs = df_month.groupby(['xsp', 'xname'])['xordernum'].nunique()
infoDictMonthly['Salesman with the Highest Number of Orders'] = list(ocs.idxmax()) + [ocs.max()]
infoDictMonthly['Salesman with the Lowest Number of Orders'] = list(ocs.idxmin()) + [ocs.min()]
infoDictMonthly['Average Order Per Salesman'] = round(ocs.mean(), 2)

occ = df_month.groupby(['xcus', 'xshort'])['xordernum'].nunique()
infoDictMonthly['Customer who gave the Highest number of Orders'] = list(occ.idxmax()) + [occ.max()]
infoDictMonthly['Customer who gave the Lowest number of Orders'] = list(occ.idxmin()) + [occ.min()]
infoDictMonthly['Average Order Per Customer'] = round(occ.mean(), 2)

oca = df_month.groupby('xdiv')['xordernum'].nunique()
infoDictMonthly['Area with the Highest Number of Orders'] = [oca.idxmax(), oca.max()]
infoDictMonthly['Area with the Lowest Number of Orders'] = [oca.idxmin(), oca.min()]
infoDictMonthly['Average Order Per Area'] = round(oca.mean(), 2)

oci = df_month.groupby(['xitem', 'xdesc'])['xordernum'].nunique()
infoDictMonthly['Items with the Highest Number of Orders'] = list(oci.idxmax()) + [oci.max()]
infoDictMonthly['Item with the Lowest Number of Orders'] = list(oci.idxmin()) + [oci.min()]
infoDictMonthly['Average Order Per Item'] = round(oci.mean(), 2)

# Customer Count
cca = df_month.groupby('xdiv')['xcus'].nunique()
infoDictMonthly['Area with the Highest Number of Customers'] = [cca.idxmax(), cca.max()]
infoDictMonthly['Area with the Lowest Number of Customers'] = [cca.idxmin(), cca.min()]

ccs = df_month.groupby(['xsp', 'xname'])['xcus'].nunique()
infoDictMonthly['Salesman with the Highest Number of Customers'] = [ccs.idxmax(), ccs.max()]
infoDictMonthly['Salesman with the Lowest Number of Customers'] = [ccs.idxmin(), ccs.min()]

cci = df_month.groupby(['xitem', 'xdesc'])['xcus'].nunique()
infoDictMonthly['Items that were Distributed the Most'] = [cci.idxmax(), cci.max()]
infoDictMonthly['Items that were Distributed the Least'] = [cci.idxmin(), cci.min()]

# Totals
infoDictMonthly['Total Number of Orders'] = df_month['xordernum'].nunique()
infoDictMonthly['Total Number of Customers'] = df_month['xcus'].nunique()
infoDictMonthly['Total Units Sold this Month'] = df_sales_month['quantity'].sum() - df_returns_month['returnqty'].sum()

# Total Sales / Total Returns / Net Sales this Month — computed to match
# Streamlit's own Overall Sales Analysis figures exactly (mv_sales_line_items
# for sales, the opcdt/opcrn + imtemptdt/imtemptrn UNION for returns), not
# this file's own df_main return-matching above (which nets a return
# against the ORIGINAL SALE's month via an (xordernum, xitem) join, and can
# miss/duplicate return amounts — see create_streamlit_sales/_returns'
# docstrings). Net Sales = Total Sales - Total Returns, both from the same
# Streamlit-matching source, so it reconciles exactly.
_streamlit_sales = create_streamlit_sales(ZID, thisYear, analysis_month)
_streamlit_returns = create_streamlit_returns(ZID, thisYear, analysis_month)
infoDictMonthly['Total Sales this Month'] = _streamlit_sales
infoDictMonthly['Total Returns this Month'] = _streamlit_returns
infoDictMonthly['Net Sales this Month'] = _streamlit_sales - _streamlit_returns
infoDictMonthly['Total Collection this Month'] = create_collection(ZID, thisYear, analysis_month)


# === 11. Convert Summary to DataFrame (Vertical, SL No.) ===
dict_df = pd.DataFrame({key: pd.Series(value) for key, value in infoDictMonthly.items()})
dict_df = pd.melt(dict_df, var_name='All_Info').reset_index()
dict_df = dict_df.groupby('All_Info')['value'].apply(list).to_frame().reset_index()
dict_df[[0, 1, 2, 3]] = pd.DataFrame(dict_df.value.tolist(), index=dict_df.index)
dict_df = dict_df.drop('value', axis=1)
dict_df = dict_df.fillna(0)

# 'Net Sales this Month' sorts alphabetically far away from Total Sales/
# Total Returns/Total Units Sold (the groupby above sorts by label text,
# not insertion order) — explicit ask: swap it down to sit at the same row
# 'Total Units Sold this Month' was landing on (row 41, right after Total
# Sales/Total Returns), and move Total Units Sold up to where Net Sales
# used to alphabetically sort (row 27) instead.
_labels = list(dict_df['All_Info'])
_i_net = _labels.index('Net Sales this Month')
_i_units = _labels.index('Total Units Sold this Month')
_row_order = list(range(len(dict_df)))
_row_order[_i_net], _row_order[_i_units] = _row_order[_i_units], _row_order[_i_net]
dict_df = dict_df.iloc[_row_order].reset_index(drop=True)

dict_df.insert(0, 'SL', range(1, len(dict_df) + 1))
cols = ['SL', 'All_Info'] + [c for c in [0, 1, 2, 3] if c in dict_df.columns]
dict_df = dict_df[cols]


# === 12. Export to Excel ===
INFO_FILE = "H_15_2_Zepto_Sales_Information.xlsx"
RATIOS_FILE = "H_15_2_Zepto_Sales_Ratios.xlsx"

with pd.ExcelWriter(INFO_FILE, engine='openpyxl') as writer:
    df_salesman_product.to_excel(writer, sheet_name='Salesman_Product_Sales', index=False)
    df_salesman_product_month.to_excel(writer, sheet_name='Salesman_Product_Month', index=False)
    df_datewise_product.to_excel(writer, sheet_name='Datewise_Product_Sales', index=False)
    df_areawise_product.to_excel(writer, sheet_name='Areawise_Product_Sales', index=False)
    df_customer_area_product.to_excel(writer, sheet_name='Customer_perArea_Product_Sales')

with pd.ExcelWriter(RATIOS_FILE, engine='openpyxl') as writer:
    gs.to_excel(writer, sheet_name='Net_Sales_Salesman')
    ga.to_excel(writer, sheet_name='Net_Sales_Area')
    gc.to_excel(writer, sheet_name='Net_Sales_Customer')
    gi.to_excel(writer, sheet_name='Net_Sales_Item')
    uss.to_excel(writer, sheet_name='Net_Units_Salesman')
    usa.to_excel(writer, sheet_name='Net_Units_Area')
    usc.to_excel(writer, sheet_name='Net_Units_Customer')
    usi.to_excel(writer, sheet_name='Net_Units_Item')
    ocs.to_excel(writer, sheet_name='Orders_Salesman')
    occ.to_excel(writer, sheet_name='Orders_Customer')
    oca.to_excel(writer, sheet_name='Orders_Area')
    oci.to_excel(writer, sheet_name='Orders_Item')
    cca.to_excel(writer, sheet_name='Customers_Area')
    ccs.to_excel(writer, sheet_name='Customers_Salesman')
    cci.to_excel(writer, sheet_name='Customers_Item')
    ipa = net_by(df_sales_month, df_returns_month, ['area', 'itemcode', 'itemname'], 'quantity', 'returnqty')
    ipa.to_excel(writer, sheet_name='Items_Sold_Per_Area')
    dict_df.to_excel(writer, sheet_name='Overall_Summary', index=False)

    # Rect returns
    df_rectreturn = create_rectreturn(ZID)
    df_rectreturn = df_rectreturn.merge(df_prmst.rename(columns={'xemp': 'xemp'}), on='xemp', how='left')
    df_rectreturn = df_rectreturn.merge(df_caitem, on='xitem', how='left')
    df_rectreturn = df_rectreturn[df_rectreturn['xper'] == analysis_month]
    rectsalesman = df_rectreturn.groupby(['xemp', 'xname'])[['xlineamt']].sum()
    rectsalesmanarea = df_rectreturn.groupby(['xemp', 'xname', 'xarea'])[['xlineamt']].sum()
    rectarea = df_rectreturn.groupby(['xarea'])[['xlineamt']].sum()
    rectproductamt = df_rectreturn.groupby(['xitem', 'xdesc'])[['xlineamt']].sum()
    rectproductqty = df_rectreturn.groupby(['xitem', 'xdesc'])[['xqtyord']].sum()

    # Safe write (avoid empty MultiIndex crash)
    def safe_to_excel(df, sheet_name):
        if not df.empty:
            df.to_excel(writer, sheet_name=sheet_name)
        else:
            pd.DataFrame({"Status": [f"No data for {sheet_name}"]}).to_excel(writer, sheet_name=sheet_name, index=False)

    safe_to_excel(rectsalesman, 'Rect_Salesman')
    safe_to_excel(rectsalesmanarea, 'Rect_Salesman_Area')
    safe_to_excel(rectarea, 'Rect_Area')
    safe_to_excel(rectproductamt, 'Rect_Product_Amt')
    safe_to_excel(rectproductqty, 'Rect_Product_Qty')


# === 13. Send Email ===
try:
    recipients = get_email_recipients(os.path.splitext(os.path.basename(__file__))[0])
    print(f"📬 Recipients: {recipients}")
except Exception as e:
    print(f"⚠️ Fallback: {e}")
    recipients = ["ithmbrbd@gmail.com", "zepto.sales1@gmail.com"]

subject = f"H_15.2 Zepto Sales Report – {analysis_month:02d}-{thisYear}"
body_text = "Please find the monthly sales reports for Zepto Chemicals attached."

send_mail(
    subject=subject,
    bodyText=body_text,
    attachment=[INFO_FILE, RATIOS_FILE],
    recipient=recipients,
    html_body=[(dict_df, "Monthly Performance Summary")]
)

print("✅ H_15.2 completed successfully.")