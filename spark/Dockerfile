FROM apache/spark:3.4.1

WORKDIR /app

COPY spark_consumer.py .

CMD ["spark-submit", "--packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.1", "spark_consumer.py"]
