import sys
import csv
from datetime import datetime
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, upper, trim, count, avg, sum as spark_sum, format_string, lit, round

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "Member3_Spark"))
from spark_consumer import create_customer_stream

spark = SparkSession.builder.appName("Member5_CustomerBehaviorAnalysis").config("spark.sql.shuffle.partitions", "2").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

OUTPUT_DIR = Path(__file__).resolve().parent / "output"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

CSV_COLUMNS = ["analysis_type", "dimension", "category", "total_customers", "churned_customers", "churn_rate", "batch_id", "processed_at"]

# Read Customer Stream
customer_df = create_customer_stream(spark).filter(
    col("customerID").isNotNull() & col("Churn").isNotNull()
).withColumn(
    "churn_flag", when(upper(trim(col("Churn"))) == "YES", 1).otherwise(0)
)

# Create Standard Results
def create_analysis_result(df, group_column, analysis_type, dimension):
    results = df.withColumn(
        "_category",
        when(col(group_column).isNull(), "Unknown").otherwise(col(group_column).cast("string"))
    ).groupBy("_category").agg(
        count("*").alias("total_customers"),
        spark_sum("churn_flag").alias("churned_customers"),
        round(avg("churn_flag") * 100, 2).alias("churn_rate")
    )

    return results.select(
        lit(analysis_type).alias("analysis_type"),
        lit(dimension).alias("dimension"),
        col("_category").alias("category"),
        "total_customers", "churned_customers", "churn_rate"
    )

# Display Results
def display_results(results, title, sort_by="category", descending=False):
    print(f"\n{title}")
    ordered = results.orderBy(col(sort_by).desc() if descending else col(sort_by))
    ordered.select(
        "category", "total_customers", "churned_customers",
        format_string("%.2f%%", col("churn_rate")).alias("churn_rate")
    ).show(truncate=False)

# Subscription Behavior
def subscription_behavior(df):
    print("\n========== SUBSCRIPTION BEHAVIOR ==========")

    tenure_df = df.withColumn(
        "tenure_group",
        when(col("tenure").isNull(), "Unknown")
        .when(col("tenure") <= 12, "0-12 Months")
        .when(col("tenure") <= 24, "13-24 Months")
        .when(col("tenure") <= 48, "25-48 Months")
        .otherwise("49+ Months")
    )

    tenure = create_analysis_result(tenure_df, "tenure_group", "Subscription", "Tenure")
    contract = create_analysis_result(df, "Contract", "Subscription", "Contract")

    display_results(tenure, "Churn Rate by Subscription Duration:")
    display_results(contract, "Churn Rate by Contract Type:", "churn_rate", True)

    return [tenure, contract]

# Payment Behavior
def payment_behavior(df):
    print("\n========== PAYMENT BEHAVIOR ==========")

    payment = create_analysis_result(df, "PaymentMethod", "Payment", "PaymentMethod")
    display_results(payment, "Churn Rate by Payment Method:", "churn_rate", True)

    charges_df = df.withColumn(
        "charges_group",
        when(col("MonthlyCharges").isNull(), "Unknown")
        .when(col("MonthlyCharges") < 35, "Low Charges")
        .when(col("MonthlyCharges") < 70, "Medium Charges")
        .otherwise("High Charges")
    )

    charges = create_analysis_result(charges_df, "charges_group", "Payment", "MonthlyCharges")
    display_results(charges, "Churn Rate by Monthly Charges:")

    print("\nAverage Charges by Churn Status:")
    df.groupBy("Churn").agg(
        avg("MonthlyCharges").alias("average_monthly_charges"),
        avg("TotalCharges").alias("average_total_charges")
    ).show(truncate=False)

    return [payment, charges]

# Service Usage Behavior
def service_usage_behavior(df):
    print("\n========== SERVICE USAGE BEHAVIOR ==========")

    services = [
        "PhoneService", "MultipleLines", "InternetService",
        "OnlineSecurity", "OnlineBackup", "DeviceProtection",
        "TechSupport", "StreamingTV", "StreamingMovies"
    ]

    results = []
    for service in services:
        result = create_analysis_result(df, service, "Service Usage", service)
        display_results(result, f"Churn Rate by {service}:")
        results.append(result)

    return results

# Save Results to Three CSV Files
def save_results_to_csv(results, batch_id):
    if not results:
        return

    combined = results[0]
    for result in results[1:]:
        combined = combined.unionByName(result)

    combined = combined.withColumn("batch_id", lit(batch_id)).withColumn(
        "processed_at", lit(datetime.now().isoformat(timespec="seconds"))
    ).select(*CSV_COLUMNS)

    files = {
        "Subscription": "subscription_behavior_results.csv",
        "Payment": "payment_behavior_results.csv",
        "Service Usage": "service_usage_behavior_results.csv"
    }

    for analysis_type, filename in files.items():
        output_file = OUTPUT_DIR / filename
        rows = combined.filter(
            col("analysis_type") == analysis_type
        ).collect()

        if not rows:
            continue

        file_exists = output_file.exists() and output_file.stat().st_size > 0

        with open(output_file, "a", newline="", encoding="utf-8") as file:
            writer = csv.writer(file)

            if not file_exists:
                writer.writerow(CSV_COLUMNS)

            writer.writerows([
                [row[column] for column in CSV_COLUMNS]
                for row in rows
            ])

        print(f"Saved {len(rows)} rows to: {output_file}")

# Process Each Batch
def analyze_batch(batch_df, batch_id):
    print(f"\n========== PROCESSING BATCH {batch_id} ==========")

    if batch_df.isEmpty():
        print("No new customer records.")
        return

    total = batch_df.count()
    unique = batch_df.select("customerID").distinct().count()

    print("\n========== DATA VALIDATION ==========")
    print(f"Total Records: {total}")
    print(f"Unique Customers: {unique}")
    print(f"Duplicate Records: {total - unique}")

    print("\nDuplicated Customer IDs:")
    batch_df.groupBy("customerID").count().filter(col("count") > 1).show(20, truncate=False)

    results = (
        subscription_behavior(batch_df)
        + payment_behavior(batch_df)
        + service_usage_behavior(batch_df)
    )

    save_results_to_csv(results, batch_id)
    print(f"\n========== BATCH {batch_id} COMPLETED ==========")

# Start Streaming
checkpoint_path = Path(__file__).resolve().parent / "checkpoints" / "member5"

query = customer_df.writeStream.foreachBatch(analyze_batch).outputMode("append").option(
    "checkpointLocation", str(checkpoint_path)
).start()

print("\nMember 5 Customer Behavior Analysis is running...")
query.awaitTermination()
