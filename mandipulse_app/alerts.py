
import pandas as pd
from sqlalchemy import text
from database import get_database_engine


def generate_price_movement_alerts(threshold=15, max_gap_days=3):
    """
    Generate price movement alerts from historical price observations.
    Only observations within the configured date gap are compared.
    """

    engine = get_database_engine()

    query = text("""
        WITH price_changes AS (
            SELECT
                observation_date,
                market_name,
                commodity,
                variety,
                modal_price,

                LAG(modal_price) OVER (
                    PARTITION BY market_name, commodity, variety
                    ORDER BY observation_date
                ) AS previous_price,

                LAG(observation_date) OVER (
                    PARTITION BY market_name, commodity, variety
                    ORDER BY observation_date
                ) AS previous_date

            FROM historical_prices
        )

        SELECT
            observation_date,
            market_name,
            commodity,
            variety,
            modal_price,
            previous_price,
            previous_date,

            ROUND(
                (
                    (modal_price - previous_price)
                    / NULLIF(previous_price, 0)
                ) * 100,
                2
            ) AS price_change_pct

        FROM price_changes

        WHERE previous_price IS NOT NULL
          AND previous_price <> 0
          AND observation_date - previous_date <= :max_gap_days
          AND observation_date > previous_date
          AND ABS(
              (
                  (modal_price - previous_price)
                  / NULLIF(previous_price, 0)
              ) * 100
          ) >= :threshold

        ORDER BY observation_date DESC
    """)

    with engine.connect() as connection:
        movements = pd.read_sql(
            query,
            connection,
            params={
                "threshold": threshold,
                "max_gap_days": max_gap_days
            }
        )

    inserted = 0

    insert_query = text("""
        INSERT INTO price_alerts (
            alert_date,
            market_name,
            commodity,
            variety,
            alert_type,
            severity,
            current_price,
            previous_price,
            price_change_pct,
            alert_message,
            alert_status
        )

        SELECT
            :alert_date,
            :market_name,
            :commodity,
            :variety,
            'PRICE_MOVEMENT',
            :severity,
            :current_price,
            :previous_price,
            :price_change_pct,
            :alert_message,
            'NEW'

        WHERE NOT EXISTS (
            SELECT 1
            FROM price_alerts
            WHERE alert_date = :alert_date
              AND market_name = :market_name
              AND commodity = :commodity
              AND variety = :variety
              AND alert_type = 'PRICE_MOVEMENT'
        )
    """)

    with engine.begin() as connection:

        for _, row in movements.iterrows():

            change = float(row["price_change_pct"])

            if abs(change) >= 30:
                severity = "HIGH"
            elif abs(change) >= 20:
                severity = "MEDIUM"
            else:
                severity = "LOW"

            direction = (
                "increased" if change > 0 else "decreased"
            )

            message = (
                f"{row['commodity']} price {direction} by "
                f"{abs(change):.2f}% in {row['market_name']}."
            )

            result = connection.execute(
                insert_query,
                {
                    "alert_date": row["observation_date"],
                    "market_name": row["market_name"],
                    "commodity": row["commodity"],
                    "variety": row["variety"],
                    "severity": severity,
                    "current_price": row["modal_price"],
                    "previous_price": row["previous_price"],
                    "price_change_pct": change,
                    "alert_message": message
                }
            )

            inserted += result.rowcount

    return {
        "detected_movements": len(movements),
        "new_alerts_inserted": inserted
    }


def generate_anomaly_alerts():

    engine = get_database_engine()

    query = text("""
        INSERT INTO price_alerts (
            alert_date,
            market_name,
            commodity,
            variety,
            alert_type,
            severity,
            current_price,
            price_change_pct,
            alert_message,
            source_anomaly_id,
            alert_status
        )

        SELECT
            a.observation_date,
            a.market_name,
            a.commodity,
            a.variety,
            'ANOMALY',
            UPPER(a.priority),
            a.modal_price,
            a.price_change_pct,
            'Anomaly flagged for review: ' || a.anomaly_type,
            a.id,
            'NEW'

        FROM anomaly_records a

        WHERE LOWER(a.priority) IN ('high', 'medium')

          AND NOT EXISTS (
              SELECT 1
              FROM price_alerts p
              WHERE p.source_anomaly_id = a.id
                AND p.alert_type = 'ANOMALY'
          )
    """)

    with engine.begin() as connection:
        result = connection.execute(query)

    return result.rowcount


def get_price_alerts():

    engine = get_database_engine()

    query = """
        SELECT
            alert_id,
            alert_date,
            market_name,
            commodity,
            variety,
            alert_type,
            severity,
            current_price,
            previous_price,
            price_change_pct,
            alert_message,
            alert_status
        FROM price_alerts
        ORDER BY alert_date DESC, alert_id DESC
    """

    with engine.connect() as connection:
        return pd.read_sql(text(query), connection)
