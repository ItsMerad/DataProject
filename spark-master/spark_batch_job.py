from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, count, avg

# Spark Session Başlat
spark = SparkSession.builder \
    .appName("TwitterAirlineBatchAnalysis") \
    .getOrCreate()

print("--- ANALIZ BASLADI ---")

# 1. HDFS'deki CSV verisini oku (9000 portunu kullanıyoruz)
df = spark.read.option("header", "true").option("inferSchema", "true") \
    .csv("hdfs://namenode:9000/project/raw/Tweets.csv")

# 2. Analiz: Havayolu şirketine göre grupla ve sentiment oranlarını hesapla
results_df = df.groupBy("airline").agg(
    count("*").alias("total_tweets"),
    count(when(col("airline_sentiment") == "positive", True)).alias("positive_count"),
    count(when(col("airline_sentiment") == "negative", True)).alias("negative_count"),
    count(when(col("airline_sentiment") == "neutral", True)).alias("neutral_count")
).withColumn("negative_ratio", col("negative_count") / col("total_tweets"))

# 3. Sonuçları Hive'ın beklediği dizine Parquet olarak yaz
results_df.write \
    .mode("overwrite") \
    .parquet("hdfs://namenode:9000/project/batch_results_parquet/")

print("--- ANALIZ BASARIYLA TAMAMLANDI VE HDFS'E YAZILDI ---")
results_df.show()

spark.stop()