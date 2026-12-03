"""
Batch 3 : Sentiment moyen par pays et plateforme

Analyse la tonalite globale des interactions selon les pays
et les plateformes. Le sentiment va de -1 (negatif) a 1 (positif).
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

# Chemins HDFS (le CSV est charge dans HDFS par init_hdfs.sh)
HDFS = "hdfs://namenode:9000"
INPUT_PATH = f"{HDFS}/data/input/social_media_events.csv"

# Schema explicite : evite une 2e lecture complete du fichier (inferSchema)
SCHEMA = StructType([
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


spark = SparkSession.builder \
    .appName("Batch - Sentiment pays/plateforme") \
    .master("spark://spark-master:7077") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

df = spark.read.csv(INPUT_PATH, header=True, schema=SCHEMA)

print(f"\nBATCH 3 : Sentiment par pays et plateforme")
print(f"Nombre d'evenements : {df.count()}\n")



sentiment_pays = df.groupBy("country").agg(
    F.count("*").alias("nb_interactions"),
    F.round(F.avg("sentiment"), 4).alias("sentiment_moyen"),
    F.sum(F.when(F.col("sentiment") == 1, 1).otherwise(0)).alias("positifs"),
    F.sum(F.when(F.col("sentiment") == 0, 1).otherwise(0)).alias("neutres"),
    F.sum(F.when(F.col("sentiment") == -1, 1).otherwise(0)).alias("negatifs")
).orderBy(F.col("sentiment_moyen").desc())

print(" Sentiment moyen par pays ")
sentiment_pays.show(20, truncate=False)



sentiment_plat = df.groupBy("platform").agg(
    F.count("*").alias("nb_interactions"),
    F.round(F.avg("sentiment"), 4).alias("sentiment_moyen"),
    F.sum(F.when(F.col("sentiment") == 1, 1).otherwise(0)).alias("positifs"),
    F.sum(F.when(F.col("sentiment") == -1, 1).otherwise(0)).alias("negatifs")
).orderBy(F.col("sentiment_moyen").desc())

print(" Sentiment moyen par plateforme ")
sentiment_plat.show()



sentiment_croise = df.groupBy("country", "platform").agg(
    F.count("*").alias("nb_interactions"),
    F.round(F.avg("sentiment"), 4).alias("sentiment_moyen"),
    F.round(F.avg("duration_sec"), 2).alias("duree_moyenne")
).orderBy("country", F.col("sentiment_moyen").desc())

print(" Sentiment par (pays, plateforme) ")
sentiment_croise.show(50, truncate=False)


print(" Top 10 combinaisons les plus negatives ")
sentiment_croise.orderBy(F.col("sentiment_moyen").asc()).show(10, truncate=False)


print(" Sentiment moyen par thematique ")
df.groupBy("topic").agg(
    F.count("*").alias("nb_interactions"),
    F.round(F.avg("sentiment"), 4).alias("sentiment_moyen")
).orderBy(F.col("sentiment_moyen").desc()).show()


output_path = f"{HDFS}/data/output/batch_sentiment"
sentiment_croise.coalesce(1).write.mode("overwrite").parquet(output_path)
print(f"Resultats sauvegardes dans : {output_path}")

spark.stop()
