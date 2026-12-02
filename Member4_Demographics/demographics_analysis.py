
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, from_json, to_timestamp, when, lower,
    count, sum as spark_sum, lit
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType
)

# =====================================================
# 1. Project paths
# =====================================================

BASE_PATH = (
    r"D:\Big data_project\Real-time-customer-churnAnalytics-Big-Data-"
    r"\Member4_Demographics"
)

CHECKPOINT_PATH = BASE_PATH + r"\checkpoints\demographics_v1"
DATA_PATH = BASE_PATH + r"\data\customers_parquet"
RESULTS_PATH = BASE_PATH + r"\results\demographics_churn_summary"
QUALITY_PATH = BASE_PATH + r"\results\data_quality_summary"

# =====================================================
# 2. Create Spark Session
# =====================================================

spark = (
    SparkSession.builder
    .appName("Member4_Demographics_Analysis")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# =====================================================
# 3. Define JSON Schema
# =====================================================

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

# =====================================================
# 4. Read data from Kafka
# =====================================================

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "churn_clean")
    .option("startingOffsets", "earliest")
    .load()
)

# Parse JSON messages
customers = (
    kafka_stream
    .select(
        from_json(
            col("value").cast("string"),
            schema
        ).alias("data")
    )
    .select("data.*")
    .withColumn("event_time", to_timestamp(col("event_time")))
    .filter(col("customerID").isNotNull())
)

# =====================================================
# 5. Demographics analysis function
# =====================================================

def analyze_demographics(batch_df, batch_id):

    if batch_df.isEmpty():
        print(f"Batch {batch_id}: No records received.")
        return

    print(f"\nProcessing Batch: {batch_id}")

    # Save incoming records to persistent storage
    (
        batch_df.write
        .format("parquet")
        .mode("append")
        .save(DATA_PATH)
    )

    # Read all records received so far
    all_customers = spark.read.parquet(DATA_PATH)

    total_messages = all_customers.count()

    # Keep one record per customer
    unique_customers = all_customers.dropDuplicates(["customerID"])

    unique_count = unique_customers.count()
    duplicate_count = total_messages - unique_count

    # Replace missing demographic values
    unique_customers = unique_customers.fillna({
        "gender": "Unknown",
        "Location": "Unknown",
        "Dependents": "Unknown",
        "Churn": "Unknown"
    })

    unique_customers = unique_customers.withColumn(
        "SeniorCitizen",
        when(col("SeniorCitizen") == 1, "Senior")
        .when(col("SeniorCitizen") == 0, "Non-Senior")
        .otherwise("Unknown")
    )

    # Normalize churn values
    unique_customers = unique_customers.withColumn(
        "Churn",
        lower(col("Churn"))
    )

    # Calculate churn rate for one demographic dimension
    def calculate_dimension(dimension_name, column_name):

        result = (
            unique_customers
            .groupBy(col(column_name).alias("Group"))
            .agg(
                count("*").alias("Total_Customers"),
                spark_sum(
                    when(col("Churn") == "yes", 1).otherwise(0)
                ).alias("Churned_Customers")
            )
            .withColumn(
                "Dimension",
                lit(dimension_name)
            )
            .withColumn(
                "Churn_Rate_Percent",
                (
                    col("Churned_Customers") /
                    col("Total_Customers")
                ) * 100
            )
            .select(
                "Dimension",
                "Group",
                "Total_Customers",
                "Churned_Customers",
                "Churn_Rate_Percent"
            )
        )

        return result

    # Analyze the four available demographic factors
    gender_results = calculate_dimension("Gender", "gender")

    location_results = calculate_dimension("Location", "Location")

    senior_results = calculate_dimension(
        "SeniorCitizen",
        "SeniorCitizen"
    )

    dependents_results = calculate_dimension(
        "Dependents",
        "Dependents"
    )

    # Combine all demographic results
    final_results = (
        gender_results
        .unionByName(location_results)
        .unionByName(senior_results)
        .unionByName(dependents_results)
        .orderBy("Dimension", "Group")
    )

    # Save results for Member 7 / database
    (
        final_results.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(RESULTS_PATH)
    )

    # Save data quality statistics
    quality_results = spark.createDataFrame(
        [
            ("Total_Messages", total_messages),
            ("Unique_Customers", unique_count),
            ("Duplicate_Records", duplicate_count)
        ],
        ["Metric", "Value"]
    )

    (
        quality_results.coalesce(1)
        .write
        .mode("overwrite")
        .option("header", True)
        .csv(QUALITY_PATH)
    )

    print("\n========== DATA QUALITY ==========")
    print(f"Total messages: {total_messages}")
    print(f"Unique customers: {unique_count}")
    print(f"Duplicate records: {duplicate_count}")

    print("\n========== DEMOGRAPHICS RESULTS ==========")
    final_results.show(100, truncate=False)

    print("\nResults saved successfully.")


# =====================================================
# 6. Start Structured Streaming
# =====================================================

query = (
    customers.writeStream
    .foreachBatch(analyze_demographics)
    .option("checkpointLocation", CHECKPOINT_PATH)
    .start()
)

print("Member 4 Demographics Streaming is running...")

query.awaitTermination()
