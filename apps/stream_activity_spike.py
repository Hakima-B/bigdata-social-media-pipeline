"""
Stream 1 : Detection de pic d'activite en temps reel

Consomme les evenements depuis Kafka et surveille le volume
d'interactions sur des fenetres glissantes de 5 minutes.
Permet de detecter un buzz ou un evenement viral en cours.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


spark = SparkSession.builder \
    .appName("Stream - Detection pic activite") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

print("\nSTREAM 1 : Detection de pic d'activite\n")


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


activity = events \
    .withWatermark("event_time", "2 minutes") \
    .groupBy(
        F.window("event_time", "5 minutes", "1 minute"),
        "platform"
    ).agg(
        F.count("*").alias("nb_events"),
        F.approx_count_distinct("user_id").alias("nb_users_approx"),
        F.round(F.avg("duration_sec"), 2).alias("duree_moyenne")
    )


output = activity.select(
    F.col("window.start").alias("debut_fenetre"),
    F.col("window.end").alias("fin_fenetre"),
    "platform",
    "nb_events",
    "nb_users_approx",
    "duree_moyenne"
).orderBy(F.col("nb_events").desc())


query = output.writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .option("numRows", 30) \
    .trigger(processingTime="30 seconds") \
    .start()

query.awaitTermination()
