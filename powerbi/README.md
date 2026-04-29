# Power BI Dashboard Setup

## Prerequisites
- Power BI Desktop (free download: https://powerbi.microsoft.com/desktop)
- Pipeline running locally (`make up && make seed && make run-pipeline`)

## Connecting to Local Warehouse

1. Open Power BI Desktop
2. **Get Data** → **PostgreSQL database**
3. Server: `localhost:5439`
4. Database: `warehouse`
5. Credentials: username=`warehouse`, password=`warehouse123`
6. Select these tables/views:
   - `staging.daily_transaction_summary`
   - `staging.customer_360`
   - `staging.fraud_indicators`
   - `staging.aml_alerts`
   - `dwh.dim_date`

## Connecting to Azure Synapse (Production)

1. **Get Data** → **Azure Synapse Analytics**
2. Server: `<synapse-workspace>.sql.azuresynapse.net`
3. Database: `bankingdw`
4. Use Service Principal authentication (credentials from Key Vault)

---

## Recommended Dashboards

### 1. Transaction Overview (Finance)
| Visual | Fields |
|--------|--------|
| Line chart — Daily Volume | `tx_date` × `total_amount` |
| Bar chart — Channel Mix | `channel` × `transaction_count` |
| Card — Total Transactions | `SUM(transaction_count)` |
| Card — Avg Transaction Value | `AVG(avg_amount)` |
| Slicer — Date range | `tx_date` |
| Slicer — Transaction Type | `transaction_type` |

### 2. Fraud & Risk Dashboard
| Visual | Fields |
|--------|--------|
| KPI — Flag Rate % | `flag_rate_pct` vs target 1% |
| Heat map — Risk by channel | `channel` × `risk_tier` × `count` |
| Table — Top flagged accounts | `account_id`, `risk_score`, `risk_tier` |
| Line chart — Flag rate trend | `tx_date` × `flag_rate_pct` |
| Donut — Risk tier distribution | `risk_tier` × count |

### 3. Customer Analytics
| Visual | Fields |
|--------|--------|
| Bar chart — Segment distribution | `customer_segment` × count |
| Scatter — CLV vs Churn Risk | `lifetime_spend` × `days_since_last_txn` |
| Table — High churn risk customers | filter `churn_risk = high` |
| Map — Customers by country | `country` × `total_transactions` |
| Card — Avg CLV (Premium) | filter `customer_segment = premium` |

### 4. AML Compliance
| Visual | Fields |
|--------|--------|
| Table — AML alerts | `alert_type`, `account_id`, `amount`, `tx_date` |
| Bar chart — Alert types | `alert_type` × `alert_count` |
| Line chart — Alert trend | `tx_date` × count |
| Card — Total AML flags | `COUNT(transaction_id)` |

---

## Connecting Production Azure to Power BI Service

1. Publish report from Power BI Desktop to Power BI Service
2. In Power BI Service: **Dataset Settings** → **Gateway**
3. Use **Azure Synapse Analytics** connector (no gateway needed)
4. Set up **Scheduled Refresh** — hourly (matches pipeline schedule)

This gives your stakeholders a live dashboard refreshed every hour,
powered by the CDC pipeline running on Azure.
