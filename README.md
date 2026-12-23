# MandiPulse
## Smart Food Price Intelligence & Procurement Advisor
## Introduction

MandiPulse is a data-driven agricultural market intelligence platform.
It analyzes historical commodity prices, identifies unusual price movements,
forecasts future prices, and supports procurement decisions.

The project combines Python, PostgreSQL, data engineering, statistical
analysis, machine learning, and an interactive Streamlit dashboard.

## Project Objectives

- Collect and analyze historical agricultural market prices.
- Automate data cleaning, validation, and database ingestion.
- Compare commodity prices across agricultural markets.
- Generate short-term price forecasts.
- Detect unusual market price movements.
- Estimate procurement costs and potential savings.
- Provide interactive market intelligence.

## Key Features

1. Market Overview
2. Price Explorer
3. Price Forecasting
4. Anomaly Detection
5. Procurement Intelligence
6. Geographic Market Intelligence
7. Smart Price Alerts


## Dashboard Preview

### 1. Overview
![MandiPulse Overview](docs/screenshots/01_overview.png)

### 2. Price Explorer
![Price Explorer](docs/screenshots/02_price_explorer.png)

### 3. Forecasting
![Price Forecasting](docs/screenshots/03_forecasting.png)

### 4. Anomaly Detection
![Anomaly Detection](docs/screenshots/04_anomaly_detection.png)

### 5. Procurement Advisor
![Procurement Advisor](docs/screenshots/05_procurement_advisor.png)

### 6. Market Intelligence
![Market Intelligence](docs/screenshots/06_market_intelligence.png)

### 7. Smart Alerts
![Smart Alerts](docs/screenshots/07_smart_alerts.png)

## Technology Stack

- Python
- Pandas and NumPy
- Scikit-learn
- Matplotlib and Plotly
- PostgreSQL
- SQLAlchemy and Psycopg2
- Streamlit
- Jupyter Notebook

## Data Source

Historical agricultural market price data is collected from the CEDA Agmarknet data source.

### Current Dataset
- Commodity: Tomato
- State: Uttar Pradesh
- District: Ghaziabad
- Markets: Ghaziabad, Hapur, Muradnagar, and Noida
- Historical period: January 2023 to October 2025
- Raw observations: 2,923
- Daily aggregated observations: 2,714

The current implementation focuses on Tomato price intelligence. Future commodity expansion is planned.

## Automated ETL Pipeline

The project includes a reusable standalone ETL runner named `pipeline_runner.py`.

### Pipeline Workflow
1. Read raw agricultural price data.
2. Validate incoming records.
3. Aggregate observations into daily market prices.
4. Compare incoming data with existing database records.
5. Identify new records using composite keys.
6. Support incremental database ingestion.
7. Handle execution failures.
8. Maintain ETL execution logs.

The runner supports preview mode by default. Actual database insertion requires the explicit `--execute` argument.

## PostgreSQL Database

Database name: `Mandi_plus`

| Table | Purpose |
|---|---|
| historical_prices | Historical commodity prices |
| forecast_predictions | Forecast results |
| anomaly_records | Detected price anomalies |
| procurement_recommendations | Procurement analysis |
| market_master | Market information |
| etl_execution_log | ETL execution history |
| price_alerts | Generated price alerts |

## Installation and Setup

### 1. Clone the Repository
```bash
git clone https://github.com/rishupandey80/-MandiPulse.git
cd MandiPulse
```


### 2. Create a Virtual Environment
```bash
python -m venv venv
```

Activate on Windows:
```powershell
.\venv\Scripts\Activate.ps1
```

### 3. Install Dependencies
```bash
pip install -r requirements.txt
```

### 4. Configure PostgreSQL
Install PostgreSQL and create the database:
```sql
CREATE DATABASE "Mandi_plus";
```
Initialize the required application tables using the project's database setup.

### 5. Configure Streamlit Secrets
Create `mandipulse_app/.streamlit/secrets.toml` locally:
```toml
DB_PASSWORD = "YOUR_POSTGRESQL_PASSWORD"
```
Never upload this file or real credentials to GitHub.

### 6. Run the Dashboard
```bash
streamlit run mandipulse_app/app.py
```

## Running the Standalone ETL Pipeline

The runner reads PostgreSQL credentials from environment variables.
Set the password securely in Windows PowerShell:
```powershell
$securePassword = Read-Host "Enter PostgreSQL password" -AsSecureString
$env:MANDIPULSE_DB_PASSWORD = [System.Net.NetworkCredential]::new("", $securePassword).Password
```

Run in preview mode (default):
```powershell
python pipeline_runner.py
```

Enable actual database insertion:
```powershell
python pipeline_runner.py --execute
```

Use a custom CSV file:
```powershell
python pipeline_runner.py --raw-file "path/to/data.csv"
```

Clear the temporary password after execution:
```powershell
Remove-Item Env:MANDIPULSE_DB_PASSWORD -ErrorAction SilentlyContinue
Remove-Variable securePassword -ErrorAction SilentlyContinue
```

## Project Structure

```text
Mandi Pulse/
├── app/
├── dashboard/
├── data/
│   ├── raw/
│   ├── processed/
│   ├── external/
│   ├── dashboard/
│   └── checkpoints/
├── database/
├── mandipulse_app/
│   ├── .streamlit/
│   ├── app.py
│   ├── database.py
│   └── alerts.py
├── models/
├── notebooks/
├── reports/
├── src/
│   ├── analysis/
│   ├── data_cleaning/
│   ├── data_collection/
│   └── forecasting/
├── logs/
├── pipeline_runner.py
├── requirements.txt
├── .gitignore
└── README.md
```

The project also includes Jupyter notebooks for data collection, cleaning, feature engineering, forecasting, anomaly detection, procurement intelligence, geographic analysis, database integration, and pipeline orchestration.

## Analytical Components

- Historical price analysis.
- Feature engineering.
- Time-series forecasting and model evaluation.
- Statistical anomaly detection and review.
- Geographic market analysis.
- Procurement cost and potential savings estimation.

Forecasts and procurement recommendations are analytical estimates, not guaranteed future prices or realized savings. Detected anomalies are signals for review, not confirmed fraud or errors.

## Security

- Database credentials are stored outside source code.
- Streamlit secrets are excluded through `.gitignore`.
- Environment files, local backups, and temporary files are excluded.
- Standalone ETL execution uses environment-based credentials.

Never commit passwords, API credentials, or private database configuration.

## Future Enhancements

- Expand support for multiple agricultural commodities.
- Integrate additional agricultural market data sources.
- Improve forecasting and model evaluation.
- Enhance geographic market intelligence.
- Introduce configurable market and commodity alerts.

## Author

**Rishu Kumar Pandey**

Data Analytics | Python | SQL | PostgreSQL | Power BI | Machine Learning

## Project Status

MandiPulse currently includes historical Tomato price analysis, PostgreSQL integration, a standalone ETL runner, forecasting and anomaly analysis workflows, procurement intelligence, geographic analysis, and a Streamlit dashboard.

The current planned project scope is complete. Multi-commodity expansion and additional data integrations may be considered as future enhancements.
