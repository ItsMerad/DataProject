DROP TABLE IF EXISTS tweets_raw_csv;

CREATE EXTERNAL TABLE tweets_raw_csv (
    tweet_id STRING,
    airline_sentiment STRING,
    airline_sentiment_confidence DOUBLE,
    negativereason STRING,
    negativereason_confidence DOUBLE,
    airline STRING,
    airline_sentiment_gold STRING,
    name STRING,
    negativereason_gold STRING,
    retweet_count INT,
    text STRING,
    tweet_coord STRING,
    tweet_created STRING,
    tweet_location STRING,
    user_timezone STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
WITH SERDEPROPERTIES (
   "separatorChar" = ",",
   "quoteChar"     = "\"",
   "escapeChar"    = "\\"
)
STORED AS TEXTFILE
LOCATION '/project/raw/'
TBLPROPERTIES ("skip.header.line.count"="1");

-- Test query
SELECT COUNT(*) as total_tweets FROM tweets_raw_csv;
SELECT * FROM tweets_raw_csv LIMIT 5;


-- 2. Streamed Avro tablosu (Flink tarafından yazılacak)
DROP TABLE IF EXISTS tweets_stream_avro;

CREATE EXTERNAL TABLE tweets_stream_avro (
    tweet_id STRING,
    airline_sentiment STRING,
    airline STRING,
    retweet_count INT,
    text STRING,
    tweet_created STRING
)
PARTITIONED BY (dt STRING)
STORED AS AVRO
LOCATION '/project/streamed_tweets_avro/';

-- Partition'ları otomatik keşfet (Flink veri yazdıktan sonra çalıştır)
-- MSCK REPAIR TABLE tweets_stream_avro;


-- 3. Batch Results Parquet tablosu (Spark tarafından yazılacak)
DROP TABLE IF EXISTS batch_airline_sentiment;

CREATE EXTERNAL TABLE batch_airline_sentiment (
    airline STRING,
    total_tweets BIGINT,
    positive_count BIGINT,
    negative_count BIGINT,
    neutral_count BIGINT,
    negative_ratio DOUBLE
)
STORED AS PARQUET
LOCATION '/project/batch_results_parquet/';

-- Spark job çalıştırıldıktan sonra test et
-- SELECT * FROM batch_airline_sentiment ORDER BY negative_ratio DESC;


-- Yardımcı sorgular
-- Tüm tabloları listele
SHOW TABLES;

-- Tablo yapısını göster
DESCRIBE FORMATTED tweets_raw_csv;
DESCRIBE FORMATTED tweets_stream_avro;
DESCRIBE FORMATTED batch_airline_sentiment;