"""
Stream 2 : Surveillance du sentiment en temps reel par thematique

Observe l'evolution du sentiment par topic au fil du temps.
Utile pour reperer rapidement une montee de reactions negatives
ou positives sur un sujet donne.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


spark = SparkSession.builder \
    .appName("Stream - Sentiment temps reel") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("\nSTREAM 2 : Sentiment en temps reel par thematique\n")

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

sentiment_window = events \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(
        F.window("event_time", "5 minutes", "1 minute"),
        "topic"
    ).agg(
        F.count("*").alias("nb_events"),
        F.round(F.avg("sentiment"), 4).alias("sentiment_moyen"),
        F.sum(F.when(F.col("sentiment") == 1, 1).otherwise(0)).alias("positifs"),
        F.sum(F.when(F.col("sentiment") == -1, 1).otherwise(0)).alias("negatifs"),
        F.sum(F.when(F.col("sentiment") == 0, 1).otherwise(0)).alias("neutres")
    )

output = sentiment_window.select(
    F.col("window.start").alias("debut_fenetre"),
    F.col("window.end").alias("fin_fenetre"),
    "topic",
    "nb_events",
    "sentiment_moyen",
    "positifs",
    "negatifs",
    "neutres",
    F.when(F.col("sentiment_moyen") > 0.3, "TRES POSITIF")
     .when(F.col("sentiment_moyen") > 0.1, "POSITIF")
     .when(F.col("sentiment_moyen") < -0.3, "TRES NEGATIF")
     .when(F.col("sentiment_moyen") < -0.1, "NEGATIF")
     .otherwise("NEUTRE")
     .alias("tendance")
).orderBy("topic", "debut_fenetre")

query = output.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .option("numRows", 40) \
    .trigger(processingTime="30 seconds") \
    .start()

query.awaitTermination()
