import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    lit,
    coalesce,
    sum,
    avg,
    count,
    countDistinct,
    when,
    lower,
    trim,
    date_trunc
)

# --------------------------------------------------
# Import Member 3 Spark Consumer
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parent.parent

MEMBER3_PATH = PROJECT_ROOT / "Member3_Spark"

sys.path.append(str(MEMBER3_PATH))

from spark_consumer import create_customer_stream


# --------------------------------------------------
# 1. Prepare Interaction Data
# --------------------------------------------------

def prepare_interaction_data(customer_df):
    """
    Prepare customer interaction columns.

    Current dataset contains:
    numAdminTickets
    numTechTickets

    Total interactions = Admin Tickets + Tech Tickets
    """

    df = customer_df.withColumn(
        "numAdminTickets",
        coalesce(
            col("numAdminTickets").cast("double"),
            lit(0.0)
        )
    ).withColumn(
        "numTechTickets",
        coalesce(
            col("numTechTickets").cast("double"),
            lit(0.0)
        )
    )

    # Calculate total interactions
    df = df.withColumn(
        "total_interactions",
        col("numAdminTickets") + col("numTechTickets")
    )

    # Standardize churn status
    df = df.withColumn(
        "churn_status",
        when(
            lower(trim(col("Churn"))) == "yes", "Yes"
        ).when(
            lower(trim(col("Churn"))) == "no", "No"
        ).otherwise("Unknown")
    )

    return df


# --------------------------------------------------
# 2. Analyze Interactions by Churn Status
# --------------------------------------------------

def analyze_interactions_by_churn(df):

    result = (
        df.groupBy("churn_status")
        .agg(
            count("*").alias("total_records"),
            sum("numAdminTickets").alias("total_admin_tickets"),
            sum("numTechTickets").alias("total_tech_tickets"),
            sum("total_interactions").alias("total_interactions"),
            avg("total_interactions").alias("avg_interactions_per_record")
        )
    )

    return result


# --------------------------------------------------
# 3. Analyze Monthly Interaction Trends
# --------------------------------------------------

def analyze_monthly_interactions(df):

    result = (
        df.withColumn(
            "interaction_month",
            date_trunc("month", col("event_time"))
        )
        .groupBy("interaction_month", "churn_status")
        .agg(
            count("*").alias("total_records"),
            sum("total_interactions").alias("total_interactions"),
            avg("total_interactions").alias("avg_interactions_per_record"),
            sum("numAdminTickets").alias("total_admin_tickets"),
            sum("numTechTickets").alias("total_tech_tickets")
        )
    )

    return result

# --------------------------------------------------
# 4. Main Function
# --------------------------------------------------

def main():

    # Initialize Spark Session
    spark = (
        SparkSession.builder
        .appName("CustomerInteractionAnalysis")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("Starting Customer Interaction Analysis...")

    # Read the clean Kafka stream using Member 3's function
    customer_df = create_customer_stream(spark)

    # Prepare interaction data
    interaction_df = prepare_interaction_data(customer_df)

    # --------------------------------------------------
    # Analysis 1: Interactions by Churn Status
    # --------------------------------------------------

    churn_results = analyze_interactions_by_churn(
        interaction_df
    )

    churn_query = (
        churn_results.writeStream
        .queryName("interaction_analysis_by_churn")
        .format("console")
        .outputMode("complete")
        .option("truncate", "false")
        .option(
            "checkpointLocation",
            str(PROJECT_ROOT / "checkpoints" / "member6" / "churn")
        )
        .start()
    )

    # --------------------------------------------------
    # Analysis 2: Monthly Interaction Trends
    # --------------------------------------------------

    monthly_results = analyze_monthly_interactions(
        interaction_df
    )

    monthly_query = (
        monthly_results.writeStream
        .queryName("monthly_interaction_analysis")
        .format("console")
        .outputMode("complete")
        .option("truncate", "false")
        .option(
            "checkpointLocation",
            str(PROJECT_ROOT / "checkpoints" / "member6" / "monthly")
        )
        .start()
    )

    print("Interaction Analysis started successfully.")
    print("Query 1: Interactions by Churn Status")
    print("Query 2: Monthly Interaction Trends")

    # Keep streaming queries running
    spark.streams.awaitAnyTermination()


# --------------------------------------------------
# Run Application
# --------------------------------------------------

if __name__ == "__main__":
    main()
