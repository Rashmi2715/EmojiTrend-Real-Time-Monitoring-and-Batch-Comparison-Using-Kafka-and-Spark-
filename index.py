from flask import Flask, render_template, request
import psycopg2
import pandas as pd
import plotly.graph_objs as go
from datetime import datetime

app = Flask(__name__)

# PostgreSQL connection config
conn_config = {
    "dbname": "emoji_stream_db",
    "user": "rashmi",
    "password": "2715",
    "host": "localhost",
    "port": "5432"
}

def get_batch_result(start, end):
    with psycopg2.connect(**conn_config) as conn:
        query = """
            SELECT emoji, COUNT(*) AS count
            FROM emoji_reactions
            WHERE timestamp BETWEEN %s AND %s
            GROUP BY emoji
            ORDER BY count DESC
            LIMIT 1;
        """
        df = pd.read_sql(query, conn, params=(start, end))
    return df.iloc[0] if not df.empty else None

def get_real_time_result(end_time):
    with psycopg2.connect(**conn_config) as conn:
        query = """
            SELECT emoji, count
            FROM emoji_trending
            WHERE inserted_at <= %s
            ORDER BY inserted_at DESC
            LIMIT 1;
        """
        df = pd.read_sql(query, conn, params=(end_time,))
    return df.iloc[0] if not df.empty else None

@app.route("/", methods=["GET", "POST"])
def dashboard():
    result = None
    plot_json = None

    if request.method == "POST":
        start_time = request.form["start_time"]
        end_time = request.form["end_time"]

        start_dt = datetime.fromisoformat(start_time)
        end_dt = datetime.fromisoformat(end_time)

        batch = get_batch_result(start_dt, end_dt)
        realtime = get_real_time_result(end_dt)

        result = {
            "start_time": start_dt,
            "end_time": end_dt,
            "batch_emoji": batch["emoji"] if batch is not None else "N/A",
            "batch_count": int(batch["count"]) if batch is not None else 0,
            "realtime_emoji": realtime["emoji"] if realtime is not None else "N/A",
            "realtime_count": int(realtime["count"]) if realtime is not None else 0,
        }

        # Plot comparison
        fig = go.Figure(data=[
            go.Bar(name="Batch", x=["Emoji"], y=[result["batch_count"]], text=[result["batch_emoji"]]),
            go.Bar(name="Real-Time", x=["Emoji"], y=[result["realtime_count"]], text=[result["realtime_emoji"]])
        ])
        fig.update_layout(barmode="group", title="Emoji Usage Comparison", yaxis_title="Count")
        plot_json = fig.to_html(full_html=False)

    return render_template("dashboard.html", result=result, plot_json=plot_json)

if __name__ == "__main__":
    app.run(debug=True)
