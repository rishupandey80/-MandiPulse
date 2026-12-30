import streamlit as st
import pandas as pd
from sqlalchemy import create_engine, text
from urllib.parse import quote_plus

@st.cache_resource
def get_database_engine():
    db_user = st.secrets.get("DB_USER", "postgres")
    db_password = quote_plus(st.secrets["DB_PASSWORD"])
    db_host = st.secrets.get("DB_HOST", "localhost")
    db_port = st.secrets.get("DB_PORT", "5432")
    db_name = st.secrets.get("DB_NAME", "Mandi_plus")

    connection_url = (
        f"postgresql+psycopg2://{db_user}:{db_password}"
        f"@{db_host}:{db_port}/{db_name}"
    )

    connect_args = {}
    if db_host != "localhost" and db_host != "127.0.0.1":
        connect_args["sslmode"] = "require"

    return create_engine(
        connection_url,
        connect_args=connect_args,
        pool_pre_ping=True
    )

def get_data(query):
    engine = get_database_engine()
    return pd.read_sql(text(query), engine)

def test_connection():
    try:
        engine = get_database_engine()
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
        return True
    except Exception as error:
        st.error(f"Database connection failed: {error}")
        return False
