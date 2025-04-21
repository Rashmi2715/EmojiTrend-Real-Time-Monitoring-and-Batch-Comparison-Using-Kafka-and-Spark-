import streamlit as st
import pandas as pd
import psycopg2
from datetime import datetime
import plotly.express as px

# Database connection config
def get_connection():
    return psycopg2.connect(
        host="localhost",
        port="5432",
        dbname="emoji_stream_db",
        user="rashmi",
        password="2715"
    )

# Function to query real-time results
def get_real_time_results(start_time, end_time):
    query = """
        SELECT emoji, SUM(count) AS total_count
        FROM 
        WHERE window_start >= %s AND window_end <= %s
        GROUP BY emoji
        ORDER BY total_count DESC
        LIMIT 10;
    """
    conn = get_connection()
    df = pd.read_sql(query, conn, params=(start_time, end_time))
    conn.close()
    return df

# Function to query batch results
def get_batch_results(start_time, end_time):
    query = """
        SELECT emoji, SUM(count) AS total_count
        FROM batch_results
        WHERE time_window >= %s AND time_window < %s
        GROUP BY emoji
        ORDER BY total_count DESC
        LIMIT 10;
    """
    conn = get_connection()
    df = pd.read_sql(query, conn, params=(start_time, end_time))
    conn.close()
    return df

# --- Streamlit UI ---
st.title("📊 Emoji Comparison Dashboard")

# Time window selection
start_time = st.datetime_input("Select Start Time", value=datetime(2025, 4, 17, 0, 0))
end_time = st.datetime_input("Select End Time", value=datetime(2025, 4, 17, 1, 0))

if start_time >= end_time:
    st.error("End time must be after start time.")
else:
    if st.button("Compare Results"):
        with st.spinner("Fetching data..."):
            rt_df = get_real_time_results(start_time, end_time)
            bt_df = get_batch_results(start_time, end_time)

        col1, col2 = st.columns(2)

        with col1:
            st.subheader("🔵 Real-Time Top Emojis")
            if not rt_df.empty:
                fig_rt = px.bar(rt_df, x='emoji', y='total_count', title="Real-Time Emoji Count")
                st.plotly_chart(fig_rt)
            else:
                st.info("No real-time data available for this time window.")

        with col2:
            st.subheader("🟢 Batch Top Emojis")
            if not bt_df.empty:
                fig_bt = px.bar(bt_df, x='emoji', y='total_count', title="Batch Emoji Count")
                st.plotly_chart(fig_bt)
            else:
                st.info("No batch data available for this time window.")

        # Comparison Table
        st.subheader("📊 Combined Table View")
        merged_df = pd.merge(rt_df, bt_df, on='emoji', how='outer', suffixes=('_real_time', '_batch')).fillna(0)
        st.dataframe(merged_df)

