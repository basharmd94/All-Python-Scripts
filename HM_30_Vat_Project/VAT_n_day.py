from sqlalchemy import create_engine
import pandas as pd
import numpy as np
from datetime import date, datetime, timedelta
import openpyxl
import random
import os
import datetime
import shutil
import re
# use Project config
from dotenv import load_dotenv
from sqlalchemy import text  # ← Required for parameterized queries with SQLAlchemy
import sys

# ─────────────────────────────────────────────────────────────────────
# 🌍 1. Load Environment & Setup
# ─────────────────────────────────────────────────────────────────────
load_dotenv()

# ─────────────────────────────────────────────────────────────────────
# 🧩 2. Add Root & Import Shared Modules
# ─────────────────────────────────────────────────────────────────────
CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
PROJECT_ROOT = os.path.dirname(CURRENT_DIR)
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)

from project_config import engine
from mail import send_mail, get_email_recipients


logs = {}

def rand_simple(start, end):
    num = np.random.randint(start, end)
    return num

def rand(start, end, num, total_sales):
    res = []
    for j in range(num):
        if sum(res) < total_sales:
            res.append(np.random.randint(start, end))
    return res

def rand_cust(start, end, num, total_chl):
    res = []
    for j in range(num):
        if (sum(res) < total_chl) & (len(res) < num):
            res.append(np.random.randint(start, end))
    return res

def get_sales(zid, date):
    df = pd.read_sql("""SELECT imtrn.xcus,cacus.xshort,cacus.xadd1,cacus.xadd2, imtrn.xyear, imtrn.xper, imtrn.xdate
                        FROM imtrn
                        JOIN cacus
                        ON imtrn.xcus = cacus.xcus
                        WHERE imtrn.zid = '%s'
                        AND cacus.zid = '%s'
                        AND imtrn.xdate = '%s'
                        AND imtrn.xdoctype = '%s'
                        GROUP BY imtrn.xcus,imtrn.xdate,imtrn.xyear,imtrn.xper,cacus.xshort,cacus.xadd1,cacus.xadd2
                        ORDER BY imtrn.xdate""" % (zid, zid, date, 'DO--'), con=engine)
    return df

def list_correction(l1, l2):
    if l1 != sum(l2):
        if l1 < sum(l2):
            l2[l2.index(max(l2))] = max(l2) + (l1 - sum(l2))
        elif l1 > sum(l2):
            l2[l2.index(min(l2))] = min(l2) + (l1 - sum(l2))
    return l2

def fix_list(oi_list, num):
    for x in oi_list:
        if len(oi_list) == num:
            break
        elif x % 2 == 0:
            del oi_list[oi_list.index(x)]
            for i in range(2):
                oi_list.append(x/2)
    oi_list = [int(x) for x in oi_list]
    random.shuffle(oi_list)
    return oi_list

month_change = input(str('y or n: '))  # or n manual entry (check if not n or y)
manual_date = ""
input_what = True

while input_what:
    input_date = input("please input date---  ")
    acknowledge = input(str(f"your input is [ {input_date}] . if Alright press [y] else press [n]---  "))
    if acknowledge == "y":
        manual_date = input_date
        input_what = False
    else:
        print("you selected no. Lets try again with input date ")
        input_date

manual_date_year = int(manual_date.split('-')[0])
zid = 100001

print(manual_date)
logs.update({'date': manual_date})

# read VAT analysis sheet
month_df = pd.read_excel('chl_value_list.xlsx', sheet_name='vat_analysis', engine='openpyxl').fillna(0).rename(columns={'Unnamed: 0': 'sl_no'})
# drop repetetive sl_no columns
try:
    month_df = month_df[month_df.columns.drop(list(month_df.filter(regex='sl_no')))]
except:
    pass
month_df = month_df[(month_df.T != 0).any()]
logs.update({'First Read month_df sum': month_df['s_amount'].sum()})
month_df_t = month_df
logs.update({'First Read month_df_t sum': month_df_t['s_amount'].sum()})

# read the item_df format for new month should be empty for running month should be running
item_df = pd.read_excel('chl_value_list.xlsx', sheet_name='item_ledger', engine='openpyxl')
try:
    item_df = item_df[item_df.columns.drop(list(item_df.filter(regex='Unnamed')))]
    logs.update({'First Read item_df sum': item_df['(16) Taxable Value'].sum()})
except:
    pass

# finding the total sales of all the products summed together for the month to find ratios
total_sales = (month_df_t['l1_sale'] * month_df_t['l1_price']).sum() + (month_df_t['l2_sale'] * month_df_t['l2_price']).sum() + (month_df_t['l3_sale'] * month_df_t['l3_price']).sum()
logs.update({'s_amount total calculation': total_sales})

# this is the individual challan totals used in conjunction with challan count
chl_value_df = pd.read_excel('chl_value_list.xlsx', sheet_name='chl_value_list', engine='openpyxl')
chl_value_list = chl_value_df['chl_value'].to_list()
logs.update({'chl_value_list read': chl_value_list, 'chl_value_list length': len(chl_value_list)})

# count of number of challans per day
chl_count_df = pd.read_excel('chl_value_list.xlsx', sheet_name='chl_count_list', engine='openpyxl')
chl_count_list = chl_count_df['chl_count'].to_list()
logs.update({'chl_count_list read': chl_count_list, 'chl_count_list length': len(chl_count_list)})

# total estimated challans for the whole month
chl_sum_df = pd.read_excel('chl_value_list.xlsx', sheet_name='chl_count_sum', engine='openpyxl')
try:
    chl_sum_df = chl_sum_df[chl_sum_df.columns.drop(list(chl_sum_df.filter(regex='Unnamed')))]
except:
    pass

chl_sum = chl_sum_df['chl_sum'].to_list()[0]
logs.update({'chl_sum read': chl_sum})

# no_challan signifies the number of challans for that day
if month_change == 'n':
    no_challan = chl_count_list[0]
    logs.update({'no_challan used on this day': no_challan})
    chl_count_list = chl_count_list[1:]
    logs.update({'chl_count_list after use': chl_count_list, 'chl_count_list length after use': len(chl_count_list)})
    e = pd.Series(chl_count_list)
    chl_count_df = pd.DataFrame(e).rename(columns={0: 'chl_count'})
elif month_change == 'y':
    no_challan = len(chl_value_list)
    logs.update({'no_challan used on last day': no_challan})

# get sales information from database for that day
sales_df = get_sales(zid, manual_date)
chl_value_list_n = chl_value_list[:no_challan]
logs.update({'chl_value_list_n creation with no_challan': chl_value_list_n, 'chl_value_list_n length': chl_value_list_n})

sales_df = sales_df.sample(n=len(chl_value_list_n))
sales_df['sale'] = chl_value_list_n
logs.update({'length of sales df of samples': len(sales_df)})

# create challan dict
chl_dict = sales_df.groupby(['xshort']).apply(lambda x: x[['sale', 'xadd1', 'xadd2']].values.tolist()[0]).to_dict()
logs.update({'length of chl_dict of sales people samples': len(chl_dict)})

# finalize challan value list by removing used values
chl_value_list = chl_value_list[no_challan:]
logs.update({'chl_value_list length after use': len(chl_value_list), 'chl_value_list creation with no_challan after use': chl_value_list})
f = pd.Series(chl_value_list)
chl_value_df = pd.DataFrame(f).rename(columns={0: 'chl_value'})

# empty dicts and lists for challans & itemledgers
chl_dict_final = {}
item_df_list = []
residual_chl = []  # new update

# ─────────────────────────────────────────────────────────────────────
# 🛠️ MAIN LOOP – WITH PERMANENT SAMPLE SIZE FIX
# ─────────────────────────────────────────────────────────────────────
for key, value in chl_dict.items():
    chl_value = value[0]
    logs.update({'chl_value for every iter_' + key: chl_value})
    chl_add1 = value[1]
    chl_add2 = value[2]

    # Generate a random sample size (3 to 11)
    random_sample = rand_simple(3, 12)
    print(random_sample, 'random_sample')

    # ------------------------------------------------------------
    # 🔥 FIX: Ensure we don't sample more rows than available
    # ------------------------------------------------------------
    available = len(month_df_t)
    if available == 0:
        # No products left – skip this customer, carry the full value forward
        logs.update({f"skip_{key}": "No products available"})
        residual_chl.append(chl_value)   # add entire challan value to residual
        continue

    n_to_sample = min(random_sample, available)  # cap at available rows

    # Ensure 't_sale' column exists; if not, create from s_amount
    if 't_sale' not in month_df_t.columns:
        month_df_t['t_sale'] = month_df_t['s_amount']

    # Sample safely
    sample_df = month_df_t.sample(n=n_to_sample, weights='t_sale')
    # ------------------------------------------------------------

    # find the % each product holds in this sample list
    sample_df['value_ratio'] = sample_df['s_amount'] / sample_df['s_amount'].sum()
    sample_df['chl_value'] = (sample_df['value_ratio'] * chl_value).round(0)
    sample_df['chl_sale_qty'] = (sample_df['chl_value'] / sample_df['final_price']).round(0)

    # adjust qty if it exceeds available stock (l1/l2/l3)
    condition_sale_qty = [(sample_df['chl_sale_qty'] > sample_df['l1_sale']) & (sample_df['l1_sale'] > 0) & (sample_df['l2_sale'] == 0) & (sample_df['l3_sale'] == 0),
                          (sample_df['chl_sale_qty'] > sample_df['l2_sale']) & (sample_df['l2_sale'] > 0) & (sample_df['l1_sale'] == 0) & (sample_df['l3_sale'] == 0),
                          (sample_df['chl_sale_qty'] > sample_df['l3_sale']) & (sample_df['l3_sale'] > 0) & (sample_df['l2_sale'] == 0) & (sample_df['l1_sale'] == 0)]
    choices_sale_qty = [sample_df['l1_sale'],
                       sample_df['l2_sale'],
                       sample_df['l3_sale']]
    sample_df['chl_sale_qty'] = np.select(condition_sale_qty, choices_sale_qty, default=sample_df['chl_sale_qty'])

    residual_chl_value = chl_value - (sample_df['chl_sale_qty'] * sample_df['final_price']).sum()
    if residual_chl_value != 0:
        residual_chl.append(residual_chl_value)

    # merge with month_df_t to update stock
    month_df_t = month_df_t.merge(sample_df[['Product Name', 'chl_sale_qty']], on='Product Name', how='left').fillna(0)

    # update l1/l2/l3 sales and stock
    conditions_l1 = [(month_df_t['l1_sale'] != 0) & (month_df_t['l2_sale'] == 0) & (month_df_t['l3_sale'] == 0) & (month_df_t['l1_sale'] >= month_df_t['chl_sale_qty']),
                     (month_df_t['l1_sale'] != 0) & (month_df_t['l2_sale'] != 0) & (month_df_t['l3_sale'] == 0) & (month_df_t['l1_sale'] >= month_df_t['chl_sale_qty']),
                     (month_df_t['l1_sale'] != 0) & (month_df_t['l2_sale'] == 0) & (month_df_t['l3_sale'] != 0) & (month_df_t['l1_sale'] >= month_df_t['chl_sale_qty']),
                     (month_df_t['l1_sale'] != 0) & (month_df_t['l2_sale'] != 0) & (month_df_t['l3_sale'] != 0) & (month_df_t['l1_sale'] >= month_df_t['chl_sale_qty'])]
    conditions_l2 = [(month_df_t['l1_sale'] == 0) & (month_df_t['l3_sale'] == 0) & (month_df_t['l2_sale'] != 0) & (month_df_t['l2_sale'] >= month_df_t['chl_sale_qty']),
                     (month_df_t['l1_sale'] >= 0) & (month_df_t['l1_sale'] < month_df_t['chl_sale_qty']) & (month_df_t['l3_sale'] >= 0) & (month_df_t['l2_sale'] != 0) & (month_df_t['l2_sale'] >= month_df_t['chl_sale_qty'])]
    conditions_l3 = [(month_df_t['l1_sale'] == 0) & (month_df_t['l2_sale'] == 0) & (month_df_t['l3_sale'] != 0) & (month_df_t['l3_sale'] >= month_df_t['chl_sale_qty']),
                     (month_df_t['l1_sale'] >= 0) & (month_df_t['l1_sale'] < month_df_t['chl_sale_qty']) & (month_df_t['l2_sale'] >= 0) & (month_df_t['l3_sale'] != 0) & (month_df_t['l3_sale'] >= month_df_t['chl_sale_qty'])]

    conditions_price = [(month_df_t['l1_sale'] != 0) & (month_df_t['l2_sale'] == 0) & (month_df_t['l3_sale'] == 0) & (month_df_t['l1_sale'] >= month_df_t['chl_sale_qty']),
                        (month_df_t['l1_sale'] != 0) & (month_df_t['l2_sale'] != 0) & (month_df_t['l3_sale'] == 0) & (month_df_t['l1_sale'] >= month_df_t['chl_sale_qty']),
                        (month_df_t['l1_sale'] != 0) & (month_df_t['l2_sale'] == 0) & (month_df_t['l3_sale'] != 0) & (month_df_t['l1_sale'] >= month_df_t['chl_sale_qty']),
                        (month_df_t['l1_sale'] != 0) & (month_df_t['l2_sale'] != 0) & (month_df_t['l3_sale'] != 0) & (month_df_t['l1_sale'] >= month_df_t['chl_sale_qty']),
                        (month_df_t['l1_sale'] == 0) & (month_df_t['l3_sale'] == 0) & (month_df_t['l2_sale'] != 0) & (month_df_t['l2_sale'] >= month_df_t['chl_sale_qty']),
                        (month_df_t['l1_sale'] >= 0) & (month_df_t['l1_sale'] < month_df_t['chl_sale_qty']) & (month_df_t['l3_sale'] >= 0) & (month_df_t['l2_sale'] != 0) & (month_df_t['l2_sale'] >= month_df_t['chl_sale_qty']),
                        (month_df_t['l1_sale'] == 0) & (month_df_t['l2_sale'] == 0) & (month_df_t['l3_sale'] != 0) & (month_df_t['l3_sale'] >= month_df_t['chl_sale_qty']),
                        (month_df_t['l1_sale'] >= 0) & (month_df_t['l1_sale'] < month_df_t['chl_sale_qty']) & (month_df_t['l2_sale'] >= 0) & (month_df_t['l3_sale'] != 0) & (month_df_t['l3_sale'] >= month_df_t['chl_sale_qty'])]

    choices_sale_l1 = [month_df_t['l1_sale'] - month_df_t['chl_sale_qty'],
                       month_df_t['l1_sale'] - month_df_t['chl_sale_qty'],
                       month_df_t['l1_sale'] - month_df_t['chl_sale_qty'],
                       month_df_t['l1_sale'] - month_df_t['chl_sale_qty']]
    choices_stock_l1 = [month_df_t['l1_stock'] - month_df_t['chl_sale_qty'],
                        month_df_t['l1_stock'] - month_df_t['chl_sale_qty'],
                        month_df_t['l1_stock'] - month_df_t['chl_sale_qty'],
                        month_df_t['l1_stock'] - month_df_t['chl_sale_qty']]
    choices_sale_l2 = [month_df_t['l2_sale'] - month_df_t['chl_sale_qty'],
                       month_df_t['l2_sale'] - month_df_t['chl_sale_qty']]
    choices_stock_l2 = [month_df_t['l2_stock'] - month_df_t['chl_sale_qty'],
                        month_df_t['l2_stock'] - month_df_t['chl_sale_qty']]
    choices_sale_l3 = [month_df_t['l3_sale'] - month_df_t['chl_sale_qty'],
                       month_df_t['l3_sale'] - month_df_t['chl_sale_qty']]
    choices_stock_l3 = [month_df_t['l3_stock'] - month_df_t['chl_sale_qty'],
                        month_df_t['l3_sale'] - month_df_t['chl_sale_qty']]
    choices_price = [month_df_t['l1_price'],
                     month_df_t['l1_price'],
                     month_df_t['l1_price'],
                     month_df_t['l1_price'],
                     month_df_t['l2_price'],
                     month_df_t['l2_price'],
                     month_df_t['l3_price'],
                     month_df_t['l3_price']]

    month_df_t['l1_sale'] = np.select(conditions_l1, choices_sale_l1, default=0)
    month_df_t['l1_stock'] = np.select(conditions_l1, choices_stock_l1, default=0)
    month_df_t['l2_sale'] = np.select(conditions_l2, choices_sale_l2, default=month_df_t['l2_sale'])
    month_df_t['l2_stock'] = np.select(conditions_l2, choices_stock_l2, default=month_df_t['l2_stock'])
    month_df_t['l3_sale'] = np.select(conditions_l3, choices_sale_l3, default=month_df_t['l3_sale'])
    month_df_t['l3_stock'] = np.select(conditions_l3, choices_stock_l3, default=month_df_t['l3_stock'])

    month_df_t['final_price'] = np.select(conditions_price, choices_price, 0)
    month_df_t = month_df_t[month_df_t['final_price'] != 0]
    month_df_t['s_amount'] = (month_df_t['l1_sale'] * month_df_t['l1_price']) + (month_df_t['l2_sale'] * month_df_t['l2_price']) + (month_df_t['l3_sale'] * month_df_t['l3_price'])

    month_df_t = month_df_t.drop('chl_sale_qty', axis=1)
    logs.update({'s_amount after sample use_' + key: month_df_t['s_amount'].sum()})

    # create the challan dataframe
    chl_df = pd.DataFrame(columns=[
        'Description of Goods / Services (including Brand name if applicable)',
        'Unit of Supply',
        'Quantity',
        'Unit Price',
        'Total Value',
        'Rate of Supplementary Duty',
        'Supplementary Duty',
        'VAT Rate',
        'VAT',
        'VAT including SP and VAT'])

    chl_df['Description of Goods / Services (including Brand name if applicable)'] = sample_df['Product Name']
    chl_df['Unit of Supply'] = sample_df['unit_supply']
    chl_df['Quantity'] = sample_df['chl_sale_qty']
    chl_df['Unit Price'] = sample_df['final_price']
    chl_df['Total Value'] = sample_df['final_price'] * sample_df['chl_sale_qty']
    chl_df['Rate of Supplementary Duty'] = '-'
    chl_df['Supplementary Duty'] = '-'
    chl_df['VAT Rate'] = '15%'
    chl_df['VAT'] = (chl_df['Total Value'] * 0.15).round(1)
    chl_df['VAT including SP and VAT'] = chl_df['Total Value'] + chl_df['VAT']

    add_df = pd.DataFrame(columns=[
        'Customer Name',
        'Customer BIN',
        'Customer address',
        'Distribution Location',
        'Car no.'])
    add_df.loc[len(add_df.index)] = [key, '', chl_add1, chl_add2, '']

    misc_df = pd.DataFrame(columns=['Challan no.',
                                    'Issue Date',
                                    'Issue Time'])
    misc_df.loc[len(misc_df.index)] = ['', manual_date, '']

    item_df_t = pd.DataFrame(columns=[
        'Product Name',
        '(2)Date',
        '(3) Opening Stock of Goods/Services Quantity(Unit)',
        '(4) Value (Excluding all types of Taxes)',
        '(5) Production Quantity(unit)',
        '(6) Value (Excluding all types of Taxes)',
        '(7) = (3)+(5) Total Produced Goods/Services Quantity (Unit)',
        '(8) = (4)+(6) Value (Excluding all types of Taxes)',
        '(9) Buyer/Supplier Receipt Name',
        '(10) Address',
        '(11) Registration/Enlisted/National ID No.',
        '(12) Challan Details Number',
        '(13) Date',
        '(14) Sold/Supplied Goods Description',
        '(15) Quantity',
        '(16) Taxable Value',
        '(17) Supplementary Duty(If Have)',
        '(18) VAT',
        '(19) = (7)-(15) Closing Balance of Material Quantity(Unit)',
        '(20) Value (Excluding all types of Taxes)',
        '(21) Comments'
    ])

    item_df_t['Product Name'] = chl_df['Description of Goods / Services (including Brand name if applicable)']
    item_df_t['(2)Date'] = misc_df['Issue Date'][0]
    item_df_t['(3) Opening Stock of Goods/Services Quantity(Unit)'] = 0
    item_df_t['(4) Value (Excluding all types of Taxes)'] = 0
    item_df_t['(5) Production Quantity(unit)'] = '-'
    item_df_t['(6) Value (Excluding all types of Taxes)'] = '-'
    item_df_t['(7) = (3)+(5) Total Produced Goods/Services Quantity (Unit)'] = '0'
    item_df_t['(8) = (4)+(6) Value (Excluding all types of Taxes)'] = '0'
    item_df_t['(9) Buyer/Supplier Receipt Name'] = add_df['Customer Name'][0]
    item_df_t['(10) Address'] = add_df['Distribution Location'][0]
    item_df_t['(11) Registration/Enlisted/National ID No.'] = '-'
    item_df_t['(12) Challan Details Number'] = '-'
    item_df_t['(13) Date'] = misc_df['Issue Date'][0]
    item_df_t['(14) Sold/Supplied Goods Description'] = chl_df['Description of Goods / Services (including Brand name if applicable)']
    item_df_t['(15) Quantity'] = chl_df['Quantity']
    item_df_t['(16) Taxable Value'] = chl_df['Total Value']
    item_df_t['(17) Supplementary Duty(If Have)'] = '-'
    item_df_t['(18) VAT'] = chl_df['VAT']
    item_df_t['(19) = (7)-(15) Closing Balance of Material Quantity(Unit)'] = 0
    item_df_t['(20) Value (Excluding all types of Taxes)'] = 0
    item_df_t['(21) Comments'] = '-'

    logs.update({'item_df_t Taxable value sum each iter_' + key: item_df_t['(16) Taxable Value'].sum()})
    item_df_list.append(item_df_t)

    add_df = add_df.transpose()
    misc_df = misc_df.transpose()
    logs.update({'each chl_df total value sum_' + key: chl_df['Total Value'].sum(), 'length of each chl_df': len(chl_df)})

    chl_df.insert(loc=0, column='Sl No.', value=np.arange(len(chl_df)) + 1)
    chl_df = chl_df.fillna(0)

    frames = [add_df, misc_df, chl_df]
    chl_dict_final[key] = frames

# ─── End of main loop ─────────────────────────────────────────────

# ─────────────────────────────────────────────────────────────────────
# 🔥 FIX: Handle case where no challans were created
# ─────────────────────────────────────────────────────────────────────
if not item_df_list:
    # No challans were created - log and exit gracefully
    error_msg = "WARNING: No challans were created. All products may have been exhausted or no customers had stock available."
    print(error_msg)
    logs.update({"ERROR": error_msg})
    
    # Save the current state (even if empty) to prevent data loss
    with pd.ExcelWriter('chl_value_list.xlsx') as writer:
        chl_value_df.to_excel(writer, sheet_name='chl_value_list')
        chl_count_df.to_excel(writer, sheet_name='chl_count_list')
        chl_sum_df.to_excel(writer, sheet_name='chl_count_sum')
        item_df.to_excel(writer, sheet_name='item_ledger')
        month_df_t.to_excel(writer, sheet_name='vat_analysis')
    
    # Log the error
    file = open("log.txt", 'a')
    file.write(f"-------------------------------{manual_date}---------------------------------\n")
    for k, v in logs.items():
        file.write(f"{k} : {v} \n\n")
    file.write(f"-------------------------------{'END'}---------------------------------\n\n\n")
    file.close()
    
    # Send email notification about the error
    try:
        send_mail(
            f"ERROR: No challans created for {manual_date}",
            f"No challans were created on {manual_date}. Please check log.txt for details.\n\nSummary:\n{logs}",
            recipient=['ithmbrbd@gmail.com', 'financecorp01@gmail.com'])
    except:
        print("Failed to send email notification.")
    
    # Exit the script gracefully
    sys.exit(0)

# ─────────────────────────────────────────────────────────────────────
# Continue with normal processing (only if challans were created)
# ─────────────────────────────────────────────────────────────────────

# Residual handling after loop
residual_chl_ext = [sum(i) for i in zip(residual_chl, chl_value_list)]
residual_chl_ext.extend(chl_value_list[len(residual_chl_ext):])
chl_value_list = residual_chl_ext

logs.update({"length of item df_list": len(item_df_list)})

# Combine all item_df_t into one final item ledger
item_df_final = item_df_list[0].append([x for x in item_df_list[1:]])
item_df_final = item_df_final.sort_values(by='Product Name')
item_df = item_df.append(item_df_final)

logs.update({"Last Read item_df sum": item_df['(16) Taxable Value'].sum(), "Last Read item_df length": len(item_df)})

month_df = month_df_t
logs.update({'Last Read month_df sum': month_df['s_amount'].sum(), 'Last Read month_df length': len(month_df)})

# Save all challans to files and prepare email folder
today = datetime.datetime.today() - timedelta(1)
today_strf_date = today.strftime('%Y-%m-%d--%H-%M-%S') + "-" + str(random.randint(20, 255))
email_folder = f"email_folder/{today_strf_date}"
if not os.path.isdir(email_folder):
    os.makedirs(email_folder)

for key, value in chl_dict_final.items():
    try:
        key = re.sub('[^0-9a-zA-Z]+', '', key)
        key = key[0:20]
        key = key.replace("/", "")
    except:
        key = key.strip()
        key = key[0:20]
        key = key.replace("/", "")

    with pd.ExcelWriter('all_challan/challan_' + "_" + key + '-' + manual_date + '.xlsx') as writer:
        value[0].to_excel(writer, sheet_name=key + manual_date, startrow=0, startcol=0)
        value[1].to_excel(writer, sheet_name=key + manual_date, startrow=0, startcol=10)
        value[2].to_excel(writer, sheet_name=key + manual_date, startrow=8, startcol=0)

    with pd.ExcelWriter(f'{email_folder}/challan_' + "_" + key + '-' + manual_date + '.xlsx') as writer:
        value[0].to_excel(writer, sheet_name=key + manual_date, startrow=0, startcol=0)
        value[1].to_excel(writer, sheet_name=key + manual_date, startrow=0, startcol=10)
        value[2].to_excel(writer, sheet_name=key + manual_date, startrow=8, startcol=0)

# Save updated master files
with pd.ExcelWriter('chl_value_list.xlsx') as writer:
    chl_value_df.to_excel(writer, sheet_name='chl_value_list')
    chl_count_df.to_excel(writer, sheet_name='chl_count_list')
    chl_sum_df.to_excel(writer, sheet_name='chl_count_sum')
    item_df.to_excel(writer, sheet_name='item_ledger')
    month_df.to_excel(writer, sheet_name='vat_analysis')

# Copy files to email folder
source = 'chl_value_list.xlsx'
destination = f'{email_folder}/chl_value_list.xlsx'
shutil.copy(source, destination)

# Export logs
file = open("log.txt", 'a')
file.write(f"-------------------------------{manual_date}---------------------------------\n")
for k, v in logs.items():
    file.write(f"{k} : {v} \n\n")
file.write(f"-------------------------------{'END'}---------------------------------\n\n\n")
file.close()

source_log = 'log.txt'
destination_log = f'{email_folder}/log.txt'
shutil.copy(source_log, destination_log)

# Send email with all files in the folder
file_list = os.listdir(email_folder)
file_list = [email_folder + "/" + i for i in file_list]

send_mail(
    f"HM_30 vat analysis of {today_strf_date}",
    "please see the attachment",
    attachment=file_list,
    recipient=['ithmbrbd@gmail.com', 'financecorp01@gmail.com'])