"""
Stream 3 : Analyse des sessions en temps reel

Suit les sessions utilisateurs en direct pour mesurer
l'engagement instantane. On regarde combien de sessions
sont actives, leur duree moyenne, et le nombre d'actions par session.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


spark = SparkSession.builder \
    .appName("Stream - Sessions temps reel") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("\nSTREAM 3 : Sessions en temps reel\n")

schema = StructType([
    StructField("user_id", IntegerType()),
    StructField("timestamp", StringType()),
    StructField("platform", StringType()),
    StructField("action", StringType()),
    StructField("session_id", IntegerType()),
    StructField("device", StringType()),
    StructField("country", StringType()),
    StructField("age_group", StringType()),
    StructField("lifestyle", StringType()),
    StructField("topic", StringType()),
    StructField("duration_sec", IntegerType()),
    StructField("sentiment", IntegerType())
])

raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "social_media_events") \
    .option("startingOffsets", "latest") \
    .load()

events = raw_stream.select(
    F.from_json(F.col("value").cast("string"), schema).alias("data")
).select("data.*")

events = events.withColumn(
    "event_time",
    F.to_timestamp(F.col("timestamp"), "yyyy-MM-dd HH:mm:ss")
)

session_metrics = events \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(
        F.window("event_time", "5 minutes", "1 minute"),
        "platform",
        "device"
    ).agg(
        F.approx_count_distinct("session_id").alias("nb_sessions_actives"),
        F.approx_count_distinct("user_id").alias("nb_users"),
        F.count("*").alias("nb_actions"),
        F.round(F.avg("duration_sec"), 2).alias("duree_moy_session"),
        F.round(F.sum("duration_sec"), 2).alias("temps_total_sec")
    )

output = session_metrics.select(
    F.col("window.start").alias("debut_fenetre"),
    F.col("window.end").alias("fin_fenetre"),
    "platform",
    "device",
    "nb_sessions_actives",
    "nb_users",
    "nb_actions",
    "duree_moy_session",
    "temps_total_sec"
).orderBy(F.col("nb_sessions_actives").desc())

query = output.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .option("numRows", 30) \
    .trigger(processingTime="30 seconds") \
    .start()

query.awaitTermination()
