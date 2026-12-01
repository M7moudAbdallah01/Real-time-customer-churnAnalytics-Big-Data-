
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, to_timestamp
from pyspark.sql.types import *

# 1. Define JSON Schema
schema = StructType([
    StructField("customerID", StringType(), True),
    StructField("gender", StringType(), True),
    StructField("SeniorCitizen", IntegerType(), True),
    StructField("Dependents", StringType(), True),
    StructField("tenure", IntegerType(), True),
    StructField("PhoneService", StringType(), True),
    StructField("MultipleLines", StringType(), True),
    StructField("InternetService", StringType(), True),
    StructField("OnlineSecurity", StringType(), True),
    StructField("OnlineBackup", StringType(), True),
    StructField("DeviceProtection", StringType(), True),
    StructField("TechSupport", StringType(), True),
    StructField("StreamingTV", StringType(), True),
    StructField("StreamingMovies", StringType(), True),
    StructField("Contract", StringType(), True),
    StructField("PaperlessBilling", StringType(), True),
    StructField("PaymentMethod", StringType(), True),
    StructField("MonthlyCharges", DoubleType(), True),
    StructField("TotalCharges", DoubleType(), True),
    StructField("numAdminTickets", DoubleType(), True),
    StructField("numTechTickets", IntegerType(), True),
    StructField("Churn", StringType(), True),
    StructField("Location", StringType(), True),
    StructField("event_time", StringType(), True)
])


# 2. Create Reusable Spark DataFrame
def create_customer_stream(spark):

    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "churn_clean") \
        .option("startingOffsets", "earliest") \
        .load()

    json_df = kafka_df.select(
        col("value").cast("string").alias("json")
    )

    parsed_df = json_df.select(
        from_json(col("json"), schema).alias("data")
    )

    clean_df = parsed_df.select("data.*")

    clean_df = clean_df.withColumn(
        "event_time",
        to_timestamp(col("event_time"))
    )

    return clean_df


# 3. Main Function
def main():

    spark = SparkSession.builder \
        .appName("CustomerChurnConsumer") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    customer_df = create_customer_stream(spark)

    customer_df.printSchema()

    query = customer_df.writeStream \
        .format("console") \
        .outputMode("append") \
        .option("truncate", "false") \
        .option("checkpointLocation", "checkpoints/member3") \
        .start()

    query.awaitTermination()


if __name__ == "__main__":
    main()
