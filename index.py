from flask import Flask, render_template, request, jsonify
from kafka import KafkaProducer
from emoji_dict import emoji_meanings
import json
import random
import psycopg2
from datetime import datetime, timedelta
import threading
import time

app = Flask(__name__)

# Kafka Producer setup
producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda m: json.dumps(m).encode('utf-8')
)

# PostgreSQL connection function
def get_db_connection():
    conn = psycopg2.connect(
        dbname="emoji_stream_db",
        user="rashmi",
        password="2715",
        host="localhost",
        port="5432"
    )
    conn.autocommit = True
    return conn

# Dashboard routes
@app.route('/')
def dashboard():
    return render_template('dashboard.html')

@app.route('/api/emoji_trends/realtime', methods=['GET'])
def get_realtime_trends():
    """Get real-time emoji trends from emoji_trending table with date range filter"""
    try:
        # Get query parameters for date range
        start_date = request.args.get('start_date')
        end_date = request.args.get('end_date')
        limit = request.args.get('limit', default=10, type=int)
        
        # Fallback to hours-based query if date parameters aren't provided
        hours = request.args.get('hours', default=24, type=int)
        
        conn = get_db_connection()
        cursor = conn.cursor()
        
        if start_date and end_date:
            # Query using explicit date range
            cursor.execute("""
                SELECT emoji, count, inserted_at 
                FROM emoji_trending
                WHERE inserted_at BETWEEN %s AND %s
                ORDER BY inserted_at DESC
                LIMIT %s
            """, (start_date, end_date, limit))
        else:
            # Fallback to hours-based query
            cursor.execute("""
                SELECT emoji, count, inserted_at 
                FROM emoji_trending
                WHERE inserted_at > NOW() - INTERVAL '%s hours'
                ORDER BY inserted_at DESC
                LIMIT %s
            """, (hours, limit))
        
        result = cursor.fetchall()
        trends = []
        
        for row in result:
            trends.append({
                "emoji": row[0],
                "count": row[1],
                "timestamp": row[2].isoformat() if row[2] else None
            })
            
        cursor.close()
        conn.close()
        
        return jsonify(trends)
    
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/emoji_trends/batch', methods=['GET'])
def get_batch_trends():
    """Get batch-processed emoji trends from emoji_usage_stats table with date range filter"""
    try:
        # Get query parameters for date range
        start_date = request.args.get('start_date')
        end_date = request.args.get('end_date')
        limit = request.args.get('limit', default=10, type=int)
        
        # Fallback to hours-based query
        hours = request.args.get('hours', default=24, type=int)
        
        conn = get_db_connection()
        cursor = conn.cursor()
        
        if start_date and end_date:
            # Query using explicit date range
            cursor.execute("""
                SELECT emoji, count, time_window 
                FROM emoji_usage_stats
                WHERE time_window BETWEEN %s AND %s
                ORDER BY time_window DESC
                LIMIT %s
            """, (start_date, end_date, limit))
        else:
            # Fallback to hours-based query
            cursor.execute("""
                SELECT emoji, count, time_window 
                FROM emoji_usage_stats
                WHERE time_window > NOW() - INTERVAL '%s hours'
                ORDER BY time_window DESC
                LIMIT %s
            """, (hours, limit))
        
        result = cursor.fetchall()
        trends = []
        
        for row in result:
            trends.append({
                "emoji": row[0],
                "count": row[1],
                "timestamp": row[2].isoformat() if row[2] else None
            })
            
        cursor.close()
        conn.close()
        
        return jsonify(trends)
    
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/emoji_trends/comparison', methods=['GET'])
def get_trend_comparison():
    """Get both real-time and batch emoji trends with date range filter"""
    try:
        # Get query parameters for date range
        start_date = request.args.get('start_date')
        end_date = request.args.get('end_date')
        emoji = request.args.get('emoji', default=None, type=str)
        
        # Fallback to hours-based filter
        hours = request.args.get('hours', default=24, type=int)
        
        conn = get_db_connection()
        cursor = conn.cursor()
        
        # Data for specified emoji or all emojis
        emoji_filter = ""
        
        if emoji and emoji != 'all':
            emoji_filter = "AND emoji = %s"
        
        # Prepare query parameters
        if start_date and end_date:
            # Using explicit date range
            params = [start_date, end_date]
            time_condition = "inserted_at BETWEEN %s AND %s"
            time_condition_batch = "time_window BETWEEN %s AND %s"
        else:
            # Fallback to hours-based query
            params = [hours]
            time_condition = "inserted_at > NOW() - INTERVAL '%s hours'"
            time_condition_batch = "time_window > NOW() - INTERVAL '%s hours'"
        
        if emoji and emoji != 'all':
            params.append(emoji)
        
        # Query for real-time data
        query_realtime = f"""
            SELECT emoji, count, inserted_at 
            FROM emoji_trending
            WHERE {time_condition}
            {emoji_filter}
            ORDER BY inserted_at ASC
        """
        
        cursor.execute(query_realtime, params)
        realtime_results = cursor.fetchall()
        realtime_data = []
        
        for row in realtime_results:
            realtime_data.append({
                "emoji": row[0],
                "count": row[1],
                "timestamp": row[2].isoformat() if row[2] else None
            })
        
        # Query for batch data (restart with the same params)
        if start_date and end_date:
            params = [start_date, end_date]
        else:
            params = [hours]
            
        if emoji and emoji != 'all':
            params.append(emoji)
            
        query_batch = f"""
            SELECT emoji, count, time_window 
            FROM emoji_usage_stats
            WHERE {time_condition_batch}
            {emoji_filter}
            ORDER BY time_window ASC
        """
        
        cursor.execute(query_batch, params)
        batch_results = cursor.fetchall()
        batch_data = []
        
        for row in batch_results:
            batch_data.append({
                "emoji": row[0],
                "count": row[1],
                "timestamp": row[2].isoformat() if row[2] else None
            })
            
        cursor.close()
        conn.close()
        
        return jsonify({
            "realtime": realtime_data,
            "batch": batch_data
        })
    
    except Exception as e:
        return jsonify({"error": str(e)}), 500

@app.route('/api/emojis', methods=['GET'])
def get_unique_emojis():
    """Get list of all unique emojis in the database"""
    try:
        # Get query parameters for date range to filter emojis
        start_date = request.args.get('start_date')
        end_date = request.args.get('end_date')
        
        conn = get_db_connection()
        cursor = conn.cursor()
        
        # Query to get unique emojis from both tables with optional date filter
        if start_date and end_date:
            cursor.execute("""
                SELECT DISTINCT emoji FROM (
                    SELECT emoji FROM emoji_trending
                    WHERE inserted_at BETWEEN %s AND %s
                    UNION
                    SELECT emoji FROM emoji_usage_stats
                    WHERE time_window BETWEEN %s AND %s
                ) AS unique_emojis
                ORDER BY emoji
            """, (start_date, end_date, start_date, end_date))
        else:
            cursor.execute("""
                SELECT DISTINCT emoji FROM (
                    SELECT emoji FROM emoji_trending
                    UNION
                    SELECT emoji FROM emoji_usage_stats
                ) AS unique_emojis
                ORDER BY emoji
            """)
        
        result = cursor.fetchall()
        emojis = [row[0] for row in result]
            
        cursor.close()
        conn.close()
        
        return jsonify(emojis)
    
    except Exception as e:
        return jsonify({"error": str(e)}), 500
        
if __name__ == '__main__':
    app.run(debug=True, port=5001)