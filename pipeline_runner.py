
# Import required libraries
import os
import json
import argparse
import pandas as pd

from pathlib import Path
from datetime import datetime
from tempfile import TemporaryDirectory
from sqlalchemy import create_engine, text
from sqlalchemy.engine import URL


# Define project paths
PROJECT_DIR = Path(__file__).resolve().parent

RAW_FILE = (
    PROJECT_DIR / "data" / "raw" / "price_batches"
    / "ghaziabad_tomato_2023_2025.csv"
)


# Define reusable ETL table configuration
ETL_CONFIG = {
    "historical_prices": {
        "columns": [
            "observation_date", "state_name", "district_name",
            "market_name", "commodity", "variety",
            "modal_price", "min_price", "max_price",
            "observation_count"
        ],
        "conflict_columns": [
            "observation_date", "market_name", "commodity", "variety"
        ]
    },
    "forecast_predictions": {
        "columns": [
            "forecast_date", "target_date", "market_name",
            "commodity", "variety", "forecast_horizon",
            "current_price", "predicted_price", "actual_price",
            "lower_bound", "upper_bound", "model_name"
        ],
        "conflict_columns": [
            "forecast_date", "target_date", "market_name",
            "commodity", "variety", "forecast_horizon", "model_name"
        ]
    },
    "anomaly_records": {
        "columns": [
            "observation_date", "market_name", "commodity",
            "variety", "modal_price", "robust_z_score",
            "price_change_pct", "anomaly_type", "priority",
            "review_status"
        ],
        "conflict_columns": [
            "observation_date", "market_name", "commodity",
            "variety", "anomaly_type"
        ]
    },
    "procurement_recommendations": {
        "columns": [
            "recommendation_date", "destination_market",
            "source_market", "commodity", "variety",
            "quantity_quintals", "market_price", "transport_cost",
            "landed_cost", "savings_per_quintal",
            "total_potential_savings"
        ],
        "conflict_columns": [
            "recommendation_date", "destination_market",
            "source_market", "commodity", "variety",
            "quantity_quintals"
        ]
    },
    "market_master": {
        "columns": [
            "market_name", "district_name", "state_name",
            "market_address", "pincode", "latitude",
            "longitude", "coordinate_status", "address_source"
        ],
        "conflict_columns": ["market_name"]
    }
}

# Validate the raw agricultural market price dataset
def validate_raw_data(df):

    # Create a copy to preserve the original dataset
    validated_df = df.copy()

    # Define required source columns
    required_columns = [
        "t", "cmdty", "market_id", "market_name",
        "state_id", "state_name", "district_id",
        "district_name", "variety",
        "p_min", "p_max", "p_modal"
    ]

    # Check for missing required columns
    missing_columns = [
        col for col in required_columns
        if col not in validated_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing required columns: {missing_columns}"
        )

    # Remove exact duplicate records
    validated_df = validated_df.drop_duplicates()

    # Convert dates and prices into appropriate data types
    validated_df["t"] = pd.to_datetime(
        validated_df["t"], errors="coerce"
    )

    for col in ["p_min", "p_max", "p_modal"]:
        validated_df[col] = pd.to_numeric(
            validated_df[col], errors="coerce"
        )

    # Remove records with missing required values
    validated_df = validated_df.dropna(
        subset=required_columns
    )

    # Retain only records with valid positive prices
    validated_df = validated_df[
        (validated_df["p_min"] > 0) &
        (validated_df["p_max"] > 0) &
        (validated_df["p_modal"] > 0) &
        (validated_df["p_min"] <= validated_df["p_modal"]) &
        (validated_df["p_modal"] <= validated_df["p_max"]) &
        validated_df["t"].notna()
    ]

    # Reset the DataFrame index
    return validated_df.reset_index(drop=True)

# Identify new records by comparing source keys with PostgreSQL
def get_incremental_records(source_df, db_engine, table_name):

    # Define the composite key columns
    key_columns = [
        "observation_date", "market_name", "commodity", "variety"
    ]

    # Validate destination table configuration
    if table_name not in ETL_CONFIG:
        raise ValueError("Table not configured in ETL_CONFIG")

    # Validate required source columns
    missing_columns = [
        col for col in key_columns if col not in source_df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"Missing conflict columns: {missing_columns}"
        )

    # Normalize source dates
    source_data = source_df.copy()
    source_data["observation_date"] = pd.to_datetime(
        source_data["observation_date"],
        format="mixed",
        errors="raise"
    ).dt.normalize()

    # Validate source conflict keys
    if source_data[key_columns].isnull().any().any():
        raise ValueError("Source contains NULL conflict keys")

    if source_data.duplicated(subset=key_columns).any():
        raise ValueError("Source contains duplicate conflict keys")

    # Fetch existing database keys
    query = text(f'''
        SELECT observation_date, market_name, commodity, variety
        FROM "{table_name}"
    ''')

    with db_engine.connect() as connection:
        existing_keys = pd.read_sql(query, connection)

    # Normalize database dates
    existing_keys["observation_date"] = pd.to_datetime(
        existing_keys["observation_date"],
        format="mixed",
        errors="raise"
    ).dt.normalize()

    # Return only records not already present in PostgreSQL
    comparison = source_data.merge(
        existing_keys.drop_duplicates(),
        on=key_columns,
        how="left",
        indicator=True
    )

    new_records = comparison[
        comparison["_merge"] == "left_only"
    ].drop(columns=["_merge"])

    return new_records.reset_index(drop=True)

# Insert validated records into PostgreSQL with execution logging
def run_universal_etl(file_path, table_name, pipeline_name, db_engine):

    records_processed = 0
    source_file = os.path.basename(str(file_path))

    try:
        # Validate the destination table
        if table_name not in ETL_CONFIG:
            raise ValueError("Table not configured")

        config = ETL_CONFIG[table_name]

        # Read the source CSV
        df = pd.read_csv(file_path)
        records_processed = len(df)

        if df.empty:
            raise ValueError("CSV file is empty.")

        expected_columns = config["columns"]
        conflict_columns = config["conflict_columns"]

        # Validate source columns
        missing = [c for c in expected_columns if c not in df.columns]
        extra = [c for c in df.columns if c not in expected_columns]

        if missing or extra:
            raise ValueError(
                f"Missing columns: {missing}; Unexpected columns: {extra}"
            )

        df = df[expected_columns].copy()

        # Validate conflict keys
        if df[conflict_columns].isnull().any().any():
            raise ValueError("Conflict keys contain NULL values.")

        if df.duplicated(subset=conflict_columns).any():
            raise ValueError("CSV contains duplicate conflict keys.")

        # Convert missing values to PostgreSQL NULL
        df = df.astype(object).where(pd.notna(df), None)

        # Prepare the insertion query
        columns_sql = ", ".join(f'"{c}"' for c in expected_columns)
        values_sql = ", ".join(f":{c}" for c in expected_columns)
        conflict_sql = ", ".join(f'"{c}"' for c in conflict_columns)

        insert_query = text(f'''
            INSERT INTO "{table_name}" ({columns_sql})
            VALUES ({values_sql})
            ON CONFLICT ({conflict_sql}) DO NOTHING
        ''')

        # Insert records and log success in one transaction
        with db_engine.begin() as connection:

            result = connection.execute(
                insert_query,
                df.to_dict(orient="records")
            )

            records_inserted = result.rowcount

            connection.execute(
                text("""
                    INSERT INTO etl_execution_log (
                        pipeline_name, source_file,
                        records_processed, records_inserted,
                        execution_status
                    )
                    VALUES (
                        :pipeline, :source, :processed,
                        :inserted, 'SUCCESS'
                    )
                """),
                {
                    "pipeline": pipeline_name,
                    "source": source_file,
                    "processed": records_processed,
                    "inserted": records_inserted
                }
            )

        return {
            "status": "SUCCESS",
            "processed": records_processed,
            "inserted": records_inserted,
            "skipped": records_processed - records_inserted
        }

    except Exception as error:

        # Preserve the original ETL error
        etl_error = str(error)

        # Log failure in a separate transaction
        try:
            with db_engine.begin() as connection:

                connection.execute(
                    text("""
                        INSERT INTO etl_execution_log (
                            pipeline_name, source_file,
                            records_processed, records_inserted,
                            execution_status, error_message
                        )
                        VALUES (
                            :pipeline, :source, :processed,
                            0, 'FAILED', :error
                        )
                    """),
                    {
                        "pipeline": pipeline_name,
                        "source": source_file,
                        "processed": records_processed,
                        "error": etl_error
                    }
                )

            logging_status = "FAILED EXECUTION LOGGED"

        except Exception as logging_error:
            return {
                "status": "FAILED",
                "error": etl_error,
                "logging_error": str(logging_error)
            }

        return {
            "status": "FAILED",
            "error": etl_error,
            "logging_status": logging_status
        }

# Insert validated records into PostgreSQL with execution logging

# Execute ETL only for records that are not already in PostgreSQL
def run_incremental_etl(
    file_path, table_name, pipeline_name, db_engine, dry_run=True
):

    # Validate destination table configuration
    if table_name not in ETL_CONFIG:
        raise ValueError("Table not configured")

    config = ETL_CONFIG[table_name]

    # Read the source CSV
    source_df = pd.read_csv(file_path)

    if source_df.empty:
        raise ValueError("Source CSV is empty")

    expected_columns = config["columns"]

    # Validate source columns
    missing_columns = [
        col for col in expected_columns if col not in source_df.columns
    ]
    extra_columns = [
        col for col in source_df.columns if col not in expected_columns
    ]

    if missing_columns or extra_columns:
        raise ValueError(
            f"Missing columns: {missing_columns}; "
            f"Unexpected columns: {extra_columns}"
        )

    # Identify records that are new to PostgreSQL
    incremental_df = get_incremental_records(
        source_df[expected_columns].copy(),
        db_engine,
        table_name
    )

    new_count = len(incremental_df)

    # Log successful execution when no new records are available
    if new_count == 0:

        if not dry_run:
            with db_engine.begin() as connection:
                connection.execute(
                    text("""
                        INSERT INTO etl_execution_log (
                            pipeline_name, source_file,
                            records_processed, records_inserted,
                            execution_status
                        )
                        VALUES (
                            :pipeline, :source, :processed,
                            0, 'SUCCESS'
                        )
                    """),
                    {
                        "pipeline": pipeline_name,
                        "source": Path(file_path).name,
                        "processed": len(source_df)
                    }
                )

        return {
            "status": "NO_NEW_RECORDS",
            "source_records": len(source_df),
            "new_records": 0,
            "inserted": 0
        }

    # Return a preview without modifying the database
    if dry_run:
        return {
            "status": "PREVIEW",
            "source_records": len(source_df),
            "new_records": new_count
        }

    # Save only new records temporarily for universal ETL
    with TemporaryDirectory() as temp_dir:

        incremental_file = Path(temp_dir) / Path(file_path).name
        incremental_df.to_csv(incremental_file, index=False)

        return run_universal_etl(
            str(incremental_file),
            table_name,
            pipeline_name,
            db_engine
        )

# Run the complete MandiPulse data ingestion pipeline
def run_mandipulse_pipeline(
    raw_file,
    db_engine,
    pipeline_name="mandipulse_automated_ingestion",
    dry_run=True
):

    # Record pipeline start time
    start_time = datetime.now()

    try:
        # Load the raw source dataset
        raw_df = pd.read_csv(raw_file)

        if raw_df.empty:
            raise ValueError("Raw source file is empty.")

        # Validate raw source records
        validated_df = validate_raw_data(raw_df)

        if validated_df.empty:
            raise ValueError("No valid records after validation.")

        # Aggregate validated observations into daily market records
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
                daily_min_price=("p_min", "min"),
                daily_max_price=("p_max", "max"),
                observation_count=("p_modal", "count")
            )
        )

        # Convert daily records into the PostgreSQL table format
        historical_df = daily_df.rename(
            columns={
                "t": "observation_date",
                "cmdty": "commodity",
                "daily_avg_modal_price": "modal_price",
                "daily_min_price": "min_price",
                "daily_max_price": "max_price"
            }
        )

        # Keep only the configured historical price columns
        expected_columns = ETL_CONFIG["historical_prices"]["columns"]
        historical_df = historical_df[expected_columns].copy()

        # Normalize observation dates
        historical_df["observation_date"] = pd.to_datetime(
            historical_df["observation_date"]
        ).dt.date

        # Create a temporary CSV for incremental ETL
        with TemporaryDirectory() as temp_dir:

            output_file = Path(temp_dir) / "historical_prices.csv"
            historical_df.to_csv(output_file, index=False)

            # Execute incremental database ingestion
            db_result = run_incremental_etl(
                str(output_file),
                "historical_prices",
                pipeline_name,
                db_engine,
                dry_run=dry_run
            )

        # Return pipeline execution summary
        return {
            "status": db_result["status"],
            "raw_records": len(raw_df),
            "validated_records": len(validated_df),
            "daily_records": len(daily_df),
            "database_result": db_result,
            "execution_seconds": round(
                (datetime.now() - start_time).total_seconds(), 2
            )
        }

    except Exception as error:

        # Return details if pipeline execution fails
        return {
            "status": "FAILED",
            "error": str(error),
            "execution_seconds": round(
                (datetime.now() - start_time).total_seconds(), 2
            )
        }

# Configure command-line execution for the standalone pipeline
def main():

    # Define command-line arguments
    parser = argparse.ArgumentParser(
        description="MandiPulse automated data ingestion runner"
    )

    parser.add_argument(
        "--raw-file",
        default=str(RAW_FILE),
        help="Path to the raw source CSV file"
    )

    parser.add_argument(
        "--execute",
        action="store_true",
        help="Enable actual database insertion; default is preview"
    )

    args = parser.parse_args()

    # Read PostgreSQL credentials securely from environment variables
    db_password = os.environ.get("MANDIPULSE_DB_PASSWORD")

    if not db_password:
        raise RuntimeError(
            "MANDIPULSE_DB_PASSWORD environment variable is not set."
        )

    # Build the PostgreSQL connection URL
    db_url = URL.create(
        drivername="postgresql+psycopg2",
        username=os.environ.get("MANDIPULSE_DB_USER", "postgres"),
        password=db_password,
        host=os.environ.get("MANDIPULSE_DB_HOST", "localhost"),
        port=int(os.environ.get("MANDIPULSE_DB_PORT", "5432")),
        database=os.environ.get("MANDIPULSE_DB_NAME", "Mandi_plus")
    )

    # Create the database engine
    db_engine = create_engine(db_url)

    try:
        # Test the database connection
        with db_engine.connect() as connection:
            connection.execute(text("SELECT 1"))

        print("PostgreSQL connection successful.")

        # Execute the complete pipeline
        result = run_mandipulse_pipeline(
            raw_file=args.raw_file,
            db_engine=db_engine,
            dry_run=not args.execute
        )

        # Display the pipeline result
        print(json.dumps(result, indent=4, default=str))

        if result["status"] == "FAILED":
            raise SystemExit(1)

    finally:
        # Close database connections
        db_engine.dispose()


# Run the pipeline only when executed as a standalone script
if __name__ == "__main__":
    main()
