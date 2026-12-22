
# MandiPulse standalone automated ingestion runner
# Database credentials are read from the existing Streamlit secrets file.

import json
import os
import pandas as pd
import tomllib

from pathlib import Path
from datetime import datetime
from tempfile import TemporaryDirectory
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL

PROJECT_DIR = Path(__file__).resolve().parents[2]
RAW_FILE = (
    PROJECT_DIR / "data" / "raw" / "price_batches"
    / "ghaziabad_tomato_2023_2025.csv"
)

SECRETS_FILE = (
    PROJECT_DIR / "mandipulse_app" / ".streamlit" / "secrets.toml"
)

if not SECRETS_FILE.exists():
    raise FileNotFoundError("Database secrets file was not found.")

with open(SECRETS_FILE, "rb") as secrets_file:
    secrets_data = tomllib.load(secrets_file)

if "DB_PASSWORD" not in secrets_data:
    raise KeyError("DB_PASSWORD is missing from the secrets file.")

connection_url = URL.create(
    drivername="postgresql+psycopg2",
    username="postgres",
    password=secrets_data["DB_PASSWORD"],
    host="localhost",
    port=5432,
    database="Mandi_plus"
)

engine = create_engine(connection_url, pool_pre_ping=True)



ETL_CONFIG = {'historical_prices': {'columns': ['observation_date', 'state_name', 'district_name', 'market_name', 'commodity', 'variety', 'modal_price', 'min_price', 'max_price', 'observation_count'], 'conflict_columns': ['observation_date', 'market_name', 'commodity', 'variety']}, 'forecast_predictions': {'columns': ['forecast_date', 'target_date', 'market_name', 'commodity', 'variety', 'forecast_horizon', 'current_price', 'predicted_price', 'actual_price', 'lower_bound', 'upper_bound', 'model_name'], 'conflict_columns': ['forecast_date', 'target_date', 'market_name', 'commodity', 'variety', 'forecast_horizon', 'model_name']}, 'anomaly_records': {'columns': ['observation_date', 'market_name', 'commodity', 'variety', 'modal_price', 'robust_z_score', 'price_change_pct', 'anomaly_type', 'priority', 'review_status'], 'conflict_columns': ['observation_date', 'market_name', 'commodity', 'variety', 'anomaly_type']}, 'procurement_recommendations': {'columns': ['recommendation_date', 'destination_market', 'source_market', 'commodity', 'variety', 'quantity_quintals', 'market_price', 'transport_cost', 'landed_cost', 'savings_per_quintal', 'total_potential_savings'], 'conflict_columns': ['recommendation_date', 'destination_market', 'source_market', 'commodity', 'variety', 'quantity_quintals']}, 'market_master': {'columns': ['market_name', 'district_name', 'state_name', 'market_address', 'pincode', 'latitude', 'longitude', 'coordinate_status', 'address_source'], 'conflict_columns': ['market_name']}}

def validate_raw_data(df):
    validated_df = df.copy()
    required_columns = ['t', 'cmdty', 'market_id', 'market_name', 'state_id', 'state_name', 'district_id', 'district_name', 'variety', 'p_min', 'p_max', 'p_modal']
    missing_columns = [col for col in required_columns if col not in validated_df.columns]
    if missing_columns:
        raise ValueError(f'Missing required columns: {missing_columns}')
    validated_df = validated_df.drop_duplicates()
    validated_df['t'] = pd.to_datetime(validated_df['t'], errors='coerce')
    price_columns = ['p_min', 'p_max', 'p_modal']
    for col in price_columns:
        validated_df[col] = pd.to_numeric(validated_df[col], errors='coerce')
    validated_df = validated_df.dropna(subset=required_columns)
    validated_df = validated_df[(validated_df['p_min'] > 0) & (validated_df['p_max'] > 0) & (validated_df['p_modal'] > 0)]
    validated_df = validated_df[(validated_df['p_min'] <= validated_df['p_modal']) & (validated_df['p_modal'] <= validated_df['p_max'])]
    validated_df = validated_df[validated_df['t'].notna()]
    validated_df = validated_df.reset_index(drop=True)
    return validated_df

def get_incremental_records(source_df, db_engine, table_name='historical_prices'):
    key_columns = ['observation_date', 'market_name', 'commodity', 'variety']
    if table_name not in ETL_CONFIG:
        raise ValueError('Table not configured in ETL_CONFIG')
    missing_columns = [column for column in key_columns if column not in source_df.columns]
    if missing_columns:
        raise ValueError(f'Missing required columns: {missing_columns}')
    source_data = source_df.copy()
    source_data['observation_date'] = pd.to_datetime(source_data['observation_date'], format='mixed', errors='raise').dt.normalize()
    if source_data[key_columns].isnull().any().any():
        raise ValueError('Source contains NULL conflict keys')
    if source_data.duplicated(subset=key_columns).any():
        raise ValueError('Source contains duplicate conflict keys')
    query = text(f'\n        SELECT\n            observation_date,\n            market_name,\n            commodity,\n            variety\n        FROM "{table_name}"\n    ')
    with db_engine.connect() as connection:
        existing_keys = pd.read_sql(query, connection)
    existing_keys['observation_date'] = pd.to_datetime(existing_keys['observation_date'], format='mixed', errors='raise').dt.normalize()
    comparison = source_data.merge(existing_keys.drop_duplicates(), on=key_columns, how='left', indicator=True)
    new_records = comparison[comparison['_merge'] == 'left_only'].drop(columns=['_merge'])
    return new_records.reset_index(drop=True)

def run_universal_etl(file_path, table_name, pipeline_name):
    records_processed = 0
    source_file = os.path.basename(str(file_path))
    try:
        if table_name not in ETL_CONFIG:
            raise ValueError('Table not configured')
        config = ETL_CONFIG[table_name]
        df = pd.read_csv(file_path)
        records_processed = len(df)
        if df.empty:
            raise ValueError('CSV file is empty.')
        expected_columns = config['columns']
        conflict_columns = config['conflict_columns']
        missing = [c for c in expected_columns if c not in df.columns]
        extra = [c for c in df.columns if c not in expected_columns]
        if missing or extra:
            raise ValueError(f'Missing columns: {missing}; Unexpected columns: {extra}')
        df = df[expected_columns].copy()
        if df[conflict_columns].isnull().any().any():
            raise ValueError('Conflict keys contain NULL values.')
        if df.duplicated(subset=conflict_columns).any():
            raise ValueError('CSV contains duplicate conflict keys.')
        df = df.astype(object).where(pd.notna(df), None)
        columns_sql = ', '.join((f'"{c}"' for c in expected_columns))
        values_sql = ', '.join((f':{c}' for c in expected_columns))
        conflict_sql = ', '.join((f'"{c}"' for c in conflict_columns))
        insert_query = text(f'\n            INSERT INTO "{table_name}" ({columns_sql})\n            VALUES ({values_sql})\n            ON CONFLICT ({conflict_sql}) DO NOTHING\n        ')
        with engine.begin() as connection:
            result = connection.execute(insert_query, df.to_dict(orient='records'))
            records_inserted = result.rowcount
            connection.execute(text("\n                    INSERT INTO etl_execution_log (\n                        pipeline_name, source_file,\n                        records_processed, records_inserted,\n                        execution_status\n                    )\n                    VALUES (\n                        :pipeline, :source, :processed,\n                        :inserted, 'SUCCESS'\n                    )\n                "), {'pipeline': pipeline_name, 'source': source_file, 'processed': records_processed, 'inserted': records_inserted})
        return {'status': 'SUCCESS', 'processed': records_processed, 'inserted': records_inserted, 'skipped': records_processed - records_inserted}
    except Exception as e:
        etl_error = str(e)
        try:
            with engine.begin() as connection:
                connection.execute(text("\n                        INSERT INTO etl_execution_log (\n                            pipeline_name, source_file,\n                            records_processed, records_inserted,\n                            execution_status, error_message\n                        )\n                        VALUES (\n                            :pipeline, :source, :processed,\n                            0, 'FAILED', :error\n                        )\n                    "), {'pipeline': pipeline_name, 'source': source_file, 'processed': records_processed, 'error': etl_error})
            logging_status = 'FAILED EXECUTION LOGGED'
        except Exception as logging_exception:
            logging_status = 'FAILURE LOGGING ALSO FAILED'
            return {'status': 'FAILED', 'error': etl_error, 'logging_error': str(logging_exception), 'logging_status': logging_status}
        return {'status': 'FAILED', 'error': etl_error, 'logging_status': logging_status}

def run_incremental_etl(file_path, table_name, pipeline_name, dry_run=True):
    if table_name not in ETL_CONFIG:
        raise ValueError('Table not configured')
    config = ETL_CONFIG[table_name]
    source_df = pd.read_csv(file_path)
    if source_df.empty:
        raise ValueError('Source CSV is empty')
    expected_columns = config['columns']
    missing_columns = [col for col in expected_columns if col not in source_df.columns]
    extra_columns = [col for col in source_df.columns if col not in expected_columns]
    if missing_columns or extra_columns:
        raise ValueError(f'Missing columns: {missing_columns}; Unexpected columns: {extra_columns}')
    incremental_df = get_incremental_records(source_df[expected_columns].copy(), engine, table_name)
    new_count = len(incremental_df)
    if new_count == 0:
        if not dry_run:
            with engine.begin() as connection:
                connection.execute(text("\n                        INSERT INTO etl_execution_log (\n                            pipeline_name,\n                            source_file,\n                            records_processed,\n                            records_inserted,\n                            execution_status\n                        )\n                        VALUES (\n                            :pipeline,\n                            :source,\n                            :processed,\n                            0,\n                            'SUCCESS'\n                        )\n                    "), {'pipeline': pipeline_name, 'source': Path(file_path).name, 'processed': len(source_df)})
        return {'status': 'NO_NEW_RECORDS', 'source_records': len(source_df), 'new_records': 0, 'inserted': 0}
    if dry_run:
        return {'status': 'PREVIEW', 'source_records': len(source_df), 'new_records': new_count, 'preview': incremental_df}
    with TemporaryDirectory() as temp_dir:
        incremental_file = Path(temp_dir) / Path(file_path).name
        incremental_df.to_csv(incremental_file, index=False)
        return run_universal_etl(str(incremental_file), table_name, pipeline_name)

def run_mandipulse_pipeline(
    raw_file,
    pipeline_name="mandipulse_automated_ingestion",
    dry_run=True
):

    start_time = datetime.now()

    try:
        # Load the raw source dataset
        raw_df = pd.read_csv(raw_file)

        if raw_df.empty:
            raise ValueError("Raw source file is empty.")

        # Validate raw records using the existing validation function
        validated_df = validate_raw_data(raw_df)

        if validated_df.empty:
            raise ValueError("No valid records available after validation.")

        # Aggregate observations at daily market level
        daily_df = (
            validated_df.groupby(
                [
                    "t", "state_id", "state_name",
                    "district_id", "district_name",
                    "market_id", "market_name",
                    "cmdty", "variety"
                ],
                as_index=False
            )
            .agg(
                daily_avg_modal_price=("p_modal", "mean"),
                daily_median_modal_price=("p_modal", "median"),
                daily_min_price=("p_min", "min"),
                daily_max_price=("p_max", "max"),
                observation_count=("p_modal", "count")
            )
        )

        # Map daily dataset columns to PostgreSQL schema
        historical_df = daily_df.rename(
            columns={
                "t": "observation_date",
                "cmdty": "commodity",
                "daily_avg_modal_price": "modal_price",
                "daily_min_price": "min_price",
                "daily_max_price": "max_price"
            }
        )

        # Select only the configured PostgreSQL columns
        expected_columns = ETL_CONFIG["historical_prices"]["columns"]
        historical_df = historical_df[expected_columns].copy()

        # Convert dates into Python date objects
        historical_df["observation_date"] = pd.to_datetime(
            historical_df["observation_date"]
        ).dt.date

        # Save intermediate output for incremental ETL
        with TemporaryDirectory() as temp_dir:

            output_file = Path(temp_dir) / "historical_prices.csv"

            historical_df.to_csv(output_file, index=False)

            # Run existing incremental ETL
            result = run_incremental_etl(
                str(output_file),
                "historical_prices",
                pipeline_name,
                dry_run=dry_run
            )

        return {
            "status": result["status"],
            "raw_records": len(raw_df),
            "validated_records": len(validated_df),
            "daily_records": len(daily_df),
            "database_result": result,
            "execution_seconds": round(
                (datetime.now() - start_time).total_seconds(), 2
            )
        }

    except Exception as error:

        return {
            "status": "FAILED",
            "error": str(error),
            "execution_seconds": round(
                (datetime.now() - start_time).total_seconds(), 2
            )
        }


if __name__ == "__main__":
    try:
        result = run_mandipulse_pipeline(
            RAW_FILE,
            pipeline_name="mandipulse_scheduled_ingestion",
            dry_run=False
        )

        print(json.dumps(result, indent=4, default=str))

        if result.get("status") == "FAILED":
            raise SystemExit(1)

    finally:
        engine.dispose()
