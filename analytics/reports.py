"""
Analytics Reports — Banking Pipeline

Queries the warehouse and prints a formatted summary:
  - Daily transaction volume and value
  - Top transaction channels
  - Fraud flag summary
  - Customer segment breakdown
  - AML alert counts
  - Week-over-week growth
"""
import os

import psycopg2
import psycopg2.extras
from dotenv import load_dotenv
from loguru import logger

load_dotenv()


def get_conn():
    return psycopg2.connect(
        host=os.getenv("WAREHOUSE_HOST", "localhost"),
        port=int(os.getenv("WAREHOUSE_PORT", "5439")),
        dbname=os.getenv("WAREHOUSE_DB", "warehouse"),
        user=os.getenv("WAREHOUSE_USER", "warehouse"),
        password=os.getenv("WAREHOUSE_PASSWORD", "warehouse123"),
    )


def print_report():
    conn = get_conn()
    cur  = conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor)

    print("\n" + "="*65)
    print("  BANKING LAKEHOUSE — ANALYTICS REPORT")
    print("="*65)

    # ── 30-day Transaction Summary ────────────────────────────────────
    cur.execute("""
        SELECT
            SUM(transaction_count)      AS total_transactions,
            SUM(total_amount)           AS total_volume,
            AVG(avg_amount)             AS avg_transaction_value,
            SUM(flagged_count)          AS total_flagged,
            ROUND(SUM(flagged_count)::DECIMAL
                  / NULLIF(SUM(transaction_count),0)*100,2) AS flag_rate
        FROM staging.daily_transaction_summary
        WHERE tx_date >= CURRENT_DATE - 30
    """)
    row = cur.fetchone()
    if row and row["total_transactions"]:
        print(f"\n📊 Last 30 Days")
        print(f"   Total Transactions : {int(row['total_transactions']):>12,}")
        print(f"   Total Volume       : ${float(row['total_volume']):>14,.2f}")
        print(f"   Avg Txn Value      : ${float(row['avg_transaction_value']):>14,.2f}")
        print(f"   Flagged            : {int(row['total_flagged']):>12,}  ({row['flag_rate']}%)")

    # ── Channel Mix ───────────────────────────────────────────────────
    cur.execute("""
        SELECT channel,
               SUM(transaction_count) AS count,
               SUM(total_amount) AS volume
        FROM staging.daily_transaction_summary
        WHERE tx_date >= CURRENT_DATE - 7
        GROUP BY channel ORDER BY count DESC LIMIT 5
    """)
    rows = cur.fetchall()
    if rows:
        print(f"\n🔀 Channel Mix (Last 7 Days)")
        for r in rows:
            print(f"   {r['channel']:<12}: {int(r['count']):>8,} txns | ${float(r['volume']):>14,.2f}")

    # ── Customer Segments ─────────────────────────────────────────────
    cur.execute("""
        SELECT customer_segment, COUNT(*) AS customers,
               AVG(lifetime_spend) AS avg_spend
        FROM staging.customer_360
        GROUP BY customer_segment ORDER BY avg_spend DESC
    """)
    rows = cur.fetchall()
    if rows:
        print(f"\n👥 Customer Segments")
        for r in rows:
            print(f"   {r['customer_segment']:<12}: {int(r['customers']):>6,} customers | "
                  f"avg spend ${float(r['avg_spend']):>10,.2f}")

    # ── AML Alerts ────────────────────────────────────────────────────
    cur.execute("""
        SELECT alert_type, COUNT(*) AS alert_count, SUM(amount) AS total_amount
        FROM staging.aml_alerts
        WHERE tx_date >= CURRENT_DATE - 7
        GROUP BY alert_type ORDER BY alert_count DESC
    """)
    rows = cur.fetchall()
    if rows:
        print(f"\n🚨 AML Alerts (Last 7 Days)")
        for r in rows:
            print(f"   {r['alert_type']:<20}: {int(r['alert_count']):>5,} alerts | "
                  f"${float(r['total_amount']):>12,.2f}")

    # ── Fraud Risk Tiers ──────────────────────────────────────────────
    cur.execute("""
        SELECT risk_tier, COUNT(DISTINCT account_id) AS accounts
        FROM staging.fraud_indicators
        WHERE tx_date >= CURRENT_DATE - 1
        GROUP BY risk_tier ORDER BY accounts DESC
    """)
    rows = cur.fetchall()
    if rows:
        print(f"\n🛡️  Fraud Risk Tiers (Yesterday)")
        for r in rows:
            print(f"   {r['risk_tier']:<10}: {int(r['accounts']):>6,} accounts")

    # ── WoW Growth ────────────────────────────────────────────────────
    cur.execute("""
        SELECT
            SUM(CASE WHEN tx_date >= CURRENT_DATE-7  THEN total_amount END) AS this_week,
            SUM(CASE WHEN tx_date >= CURRENT_DATE-14 AND tx_date < CURRENT_DATE-7
                     THEN total_amount END) AS last_week
        FROM staging.daily_transaction_summary
    """)
    row = cur.fetchone()
    if row and row["this_week"] and row["last_week"]:
        wow = (float(row["this_week"]) - float(row["last_week"])) \
              / float(row["last_week"]) * 100
        arrow = "▲" if wow >= 0 else "▼"
        print(f"\n📈 Week-over-Week Volume Growth: {arrow} {abs(wow):.1f}%")

    print("\n" + "="*65 + "\n")
    cur.close()
    conn.close()


if __name__ == "__main__":
    print_report()
