import os
import sys
import pandas as pd
from datetime import datetime
from sqlalchemy import create_engine, text
from sqlalchemy import text
from dotenv import load_dotenv
import warnings
# sent mail
from mail import send_mail, get_email_recipients

# ======================================================
# 1. ENV + PROJECT SETUP
# ======================================================
load_dotenv()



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
# Last 7 day of the week
last_7_day = (datetime.now() - pd.DateOffset(days=7)).strftime("%Y-%m-%d")


# 1. Added explicit column aliasing to avoid potential name collisions
# 2. Removed unused ':project' and added missing ':date'
query = text("""
    select created_at, zid, user_id customer_id, created_by, product_id,description  from feedback where created_at >= :last_7_day
""")

# Ensure ZID and target_date are defined
params = {
    "last_7_day": last_7_day
}

df = pd.read_sql_query(query, con=engine, params=params)

if df.empty:
    # Use a more descriptive error or return an empty state safely
    sys.exit(f"No AR customer data found for ZID {ZID} on {prev_date}")

# export to excel
df.to_excel("HM_38_Feedback.xlsx", index=False)

# export to excel
df.to_excel("HM_38_Feedback.xlsx", index=False)


# add body text of report_df_sum and report_cc_with_names_sum
#     subject=f"HM_36_HMBR Salesman Wise Customer Due",
bodyText=f"""
        Please find the attached report for period. 
        Here given all feedback from beginning of the period. 
        After that will send every 7 days later. \n\n Total Feedback:
        """



try:
    # Extract report name from filename
    report_name = 'HM_38_Feedback'
    # recipients = ['ithmbrbd@gmail.com', 'asaddat87@gmail.com']
    recipients = get_email_recipients(report_name)
    print(f"ðŸ“¬ Recipients: {recipients}")
except Exception as e:
    print(f"âš ï¸ Failed to fetch recipients: {e}")



# Optional: send email
send_mail(
    subject=f"HM_38_Feedback {last_7_day}",
    bodyText=bodyText,
    attachment=['HM_38_Feedback.xlsx'],
    recipient=recipients
)
