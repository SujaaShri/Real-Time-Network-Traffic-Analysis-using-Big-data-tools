from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, sum as spark_sum, count, window, current_timestamp
from pyspark.sql.types import StructType, StringType, IntegerType
import requests
import time

spark = SparkSession.builder \
    .appName("KafkaTrafficAnalyzer") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

KAFKA_TOPIC = "network-traffic"
KAFKA_BROKER = "kafka:9092"
MONITOR_URL = "http://monitor:5000/stats"

schema = StructType() \
    .add("src_ip", StringType()) \
    .add("dst_ip", StringType()) \
    .add("protocol", StringType()) \
    .add("packet_size", IntegerType())

df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", KAFKA_TOPIC) \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

json_df = df.selectExpr("CAST(value AS STRING) as json_str") \
    .select(from_json(col("json_str"), schema).alias("data")) \
    .select("data.*") \
    .withColumn("timestamp", current_timestamp())

# Rolling 30-second window, sliding every 5 seconds
protocol_counts = json_df \
    .withWatermark("timestamp", "30 seconds") \
    .groupBy(window("timestamp", "30 seconds", "5 seconds"), "protocol") \
    .agg(count("*").alias("packet_count"),
         spark_sum("packet_size").alias("total_bytes")) \
    .select("protocol", "packet_count", "total_bytes")

source_traffic = json_df \
    .withWatermark("timestamp", "30 seconds") \
    .groupBy(window("timestamp", "30 seconds", "5 seconds"), "src_ip") \
    .agg(count("*").alias("packet_count"),
         spark_sum("packet_size").alias("total_bytes")) \
    .select("src_ip", "packet_count", "total_bytes")

total_traffic = json_df \
    .withWatermark("timestamp", "30 seconds") \
    .groupBy(window("timestamp", "30 seconds", "5 seconds")) \
    .agg(count("*").alias("packet_count"),
         spark_sum("packet_size").alias("total_bytes")) \
    .select("packet_count", "total_bytes")

def handle_protocol(df, epoch_id):
    rows = df.collect()
    if not rows:
        return
    print("\n--- Protocol Stats (last 30s) ---")
    for r in rows:
        print(f"  {r['protocol']}: {r['packet_count']} packets, {r['total_bytes']} bytes")
    try:
        data = {r["protocol"]: {"packet_count": r["packet_count"],
                                 "total_bytes": int(r["total_bytes"] or 0)}
                for r in rows if r["protocol"]}
        requests.post(MONITOR_URL, json={"type": "protocol", "data": data}, timeout=2)
    except Exception as e:
        print(f"Could not post protocol stats: {e}")

def handle_top_ips(df, epoch_id):
    rows = df.collect()
    if not rows:
        return
    print("\n--- Top Source IPs (last 30s) ---")
    for r in sorted(rows, key=lambda x: x["packet_count"], reverse=True)[:5]:
        print(f"  {r['src_ip']}: {r['packet_count']} packets, {r['total_bytes']} bytes")
    try:
        data = {r["src_ip"]: {"packet_count": r["packet_count"],
                               "total_bytes": int(r["total_bytes"] or 0)}
                for r in rows if r["src_ip"]}
        requests.post(MONITOR_URL, json={"type": "top_ips", "data": data}, timeout=2)
    except Exception as e:
        print(f"Could not post IP stats: {e}")

def handle_timeseries(df, epoch_id):
    rows = df.collect()
    if not rows:
        return
    r = rows[0]
    total_bytes = int(r["total_bytes"] or 0)
    packet_count = int(r["packet_count"] or 0)
    print(f"\n--- Total (last 30s): {packet_count} packets, {total_bytes} bytes ---")
    try:
        requests.post(MONITOR_URL, json={
            "type": "timeseries",
            "data": {
                "time": time.strftime("%H:%M:%S"),
                "total_bytes": total_bytes,
                "packet_count": packet_count,
                "pps": round(packet_count / 30, 2)
            }
        }, timeout=2)
    except Exception as e:
        print(f"Could not post timeseries: {e}")

query1 = protocol_counts.writeStream \
    .outputMode("update") \
    .foreachBatch(handle_protocol) \
    .start()

query2 = source_traffic.writeStream \
    .outputMode("update") \
    .foreachBatch(handle_top_ips) \
    .start()

query3 = total_traffic.writeStream \
    .outputMode("update") \
    .foreachBatch(handle_timeseries) \
    .start()

print("Spark streaming started — waiting for data...")
spark.streams.awaitAnyTermination()
