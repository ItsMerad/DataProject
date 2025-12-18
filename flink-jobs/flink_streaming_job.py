from pyflink.table import EnvironmentSettings, TableEnvironment

# Flink ortamını oluştur
settings = EnvironmentSettings.new_instance().in_streaming_mode().build()
table_env = TableEnvironment.create(settings)

# KRİTİK AYAR: Checkpoint'i her 10 saniyede bir yap (HDFS'e yazma için şart)
table_env.get_config().get_configuration().set_string("execution.checkpointing.interval", "10s")

# 1. Kafka Kaynak (Source)
table_env.execute_sql("""
    CREATE TABLE kafka_tweets (
        tweet_id STRING,
        airline_sentiment STRING,
        airline STRING,
        text STRING
    ) WITH (
        'connector' = 'kafka',
        'topic' = 'tweets_topic',
        'properties.bootstrap.servers' = 'kafka:29092',
        'properties.group.id' = 'final_test_group_v3',
        'scan.startup.mode' = 'earliest-offset',
        'format' = 'json',
        'json.ignore-parse-errors' = 'true'
    )
""")

# 2. HDFS Hedef (Sink)
table_env.execute_sql("""
    CREATE TABLE hdfs_sink (
        tweet_id STRING,
        airline_sentiment STRING,
        airline STRING,
        text STRING
    ) WITH (
        'connector' = 'filesystem',
        'path' = 'hdfs://namenode:9000/project/streamed_tweets_avro/',
        'format' = 'avro'
    )
""")

# 3. Hata Ayıklama Sinki (TaskManager loglarında veriyi görmek için)
table_env.execute_sql("""
    CREATE TABLE debug_print (
        tweet_id STRING,
        text STRING
    ) WITH ('connector' = 'print')
""")

# 4. Akışları Başlat (İkisini aynı anda çalıştırır)
statement_set = table_env.create_statement_set()
statement_set.add_insert_sql("INSERT INTO hdfs_sink SELECT tweet_id, airline_sentiment, airline, text FROM kafka_tweets")
statement_set.add_insert_sql("""
    INSERT INTO debug_print 
    SELECT tweet_id, 
           'ALERT [' || airline || ']: ' || text 
    FROM kafka_tweets 
    WHERE airline_sentiment = 'negative'
""")
statement_set.execute()