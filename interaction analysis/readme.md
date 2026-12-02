# Customer Interaction Analysis

## 1. Overview

This module is part of the **Real-Time Customer Churn Analytics** Big Data project.

It is responsible for analyzing customer interactions and identifying their relationship with customer churn using **Apache Spark Structured Streaming**.

The module consumes customer data from the cleaned Kafka topic through the Spark Consumer developed by Member 3.

### Main Objectives

- Compare customer interaction records between churned and non-churned customers.
- Calculate total administrative and technical tickets.
- Calculate total and average interactions.
- Analyze interaction trends over time, grouped by month.
- Prepare structured analysis results for the database storage stage.

---

## 2. Project Architecture

The module is part of the following data pipeline:

```text
Kafka Producer (Member 1)
        |
        v
Apache NiFi ETL (Member 2)
        |
        v
Kafka Topic: churn_clean
        |
        v
Spark Consumer (Member 3)
        |
        v
Customer Interaction Analysis (Member 6)
        |
        v
Database Storage (Member 7)
```

The analysis module reuses the Spark DataFrame created by Member 3 instead of implementing another Kafka consumer.

---

## 3. Project Structure

Expected project structure:

```text
Real-time-customer-churnAnalytics-Big-Data/
│
├── Member3_Spark/
│   └── spark_consumer.py
│
├── interaction analysis/
│   ├── interaction_analysis.py
│   └── README.md
│
└── checkpoints/
    └── member6/
        ├── churn/
        └── monthly/
```

The analysis script imports `create_customer_stream()` from `spark_consumer.py`.

The checkpoint directories are created and used by Spark Streaming to maintain query progress and state.

---

## 4. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Main programming language |
| Apache Spark 3.5.3 | Distributed data processing |
| PySpark | Python API for Spark |
| Spark Structured Streaming | Real-time stream processing |
| Apache Kafka | Streaming data source |
| Hadoop Windows Utilities | Windows-specific Spark support |
| Java | JVM required by Apache Spark |

The Kafka connector used by the application:

```text
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
```

The connector is downloaded automatically through Spark's dependency resolution when needed.

---

## 5. Prerequisites

Before running the script, make sure the following are installed and configured:

1. Python (the development environment used Python 3.11).
2. Java JDK.
3. Apache Spark / PySpark 3.5.3.
4. Apache Kafka.
5. The Kafka topic `churn_clean`.
6. The Spark Consumer file from Member 3.
7. Hadoop Windows utilities if running locally on Windows.

### Python Environment

Create and activate a Conda environment:

```powershell
conda create -n bigdata python=3.11 -y
conda activate bigdata
```

Install PySpark:

```powershell
pip install pyspark==3.5.3
```

Check the installation:

```powershell
python --version
python -c "import pyspark; print(pyspark.__version__)"
java -version
```

The expected PySpark version is:

```text
3.5.3
```

**Important:** Spark requires a compatible Java version. This project was tested locally with Java 21, but another machine may need a different supported JDK configuration if compatibility issues occur.

---

## 6. Kafka Requirements

The Kafka broker must be running before starting the analysis script.

The application expects Kafka at:

```text
localhost:9092
```

It subscribes to the following topic:

```text
churn_clean
```

Make sure the upstream pipeline is running:

- Kafka Producer publishes the raw customer records.
- NiFi processes the records.
- NiFi publishes the cleaned records to `churn_clean`.

The analysis script reads from Kafka through Member 3's Spark Consumer.

**Important:** Starting the analysis script does not start Kafka, NiFi, or the Producer automatically.

---

## 7. Windows-Specific Configuration

### Why is Hadoop configuration needed?

When running Spark locally on Windows, some Hadoop filesystem operations require Windows native utilities.

Without the required configuration, Spark may fail with errors such as:

```text
HADOOP_HOME and hadoop.home.dir are unset
```

or:

```text
java.lang.UnsatisfiedLinkError:
NativeIO$Windows.access0
```

### Step 1: Install Hadoop Windows Utilities

The development machine used Hadoop Windows utilities located at:

```text
E:\uni\Level3\Term1\BigData\project\tools\hadoop-3.3.4
```

The folder contains:

```text
hadoop-3.3.4/
└── bin/
    ├── winutils.exe
    └── hadoop.dll
```

These utilities are Windows-specific. A Linux or macOS machine does not use this same Windows setup.

### Step 2: Configure Environment Variables

Open PowerShell and execute:

```powershell
$env:HADOOP_HOME = "E:\path\to\hadoop-3.3.4"

$env:PATH = "$env:HADOOP_HOME\bin;$env:PATH"

$env:JAVA_TOOL_OPTIONS = "-Djava.library.path=$env:HADOOP_HOME\bin"
```

**Important:** Replace the example path with the actual Hadoop utilities location on your machine.

Set `HADOOP_HOME` before constructing `JAVA_TOOL_OPTIONS`.

### Step 3: Verify the Configuration

```powershell
echo $env:HADOOP_HOME

where.exe winutils

echo $env:JAVA_TOOL_OPTIONS
```

Make sure the paths point to the correct Hadoop installation.

These commands configure the current PowerShell session. If you open another terminal, you may need to configure the variables again, unless you have configured them permanently in Windows.

---

## 8. Running the Application

### Step 1: Activate the Environment

```powershell
conda activate bigdata
```

### Step 2: Navigate to the Analysis Folder

```powershell
cd "path\to\Real-time-customer-churnAnalytics-Big-Data\interaction analysis"
```

### Step 3: Run the Script

```powershell
python interaction_analysis.py
```

Spark will initialize, resolve the Kafka connector dependency if necessary, subscribe to `churn_clean`, and start the analysis queries.

---

## 9. Analysis Queries

The application executes two independent streaming queries.

### Query 1: Interactions by Churn Status

Groups incoming records by:

```text
churn_status
```

Calculates:

| Output Column | Description |
|---|---|
| churn_status | Customer churn status |
| total_records | Number of incoming records |
| total_admin_tickets | Total administrative tickets |
| total_tech_tickets | Total technical tickets |
| total_interactions | Sum of administrative and technical tickets |
| avg_interactions_per_record | Average interactions per record |

### Query 2: Monthly Interaction Analysis

Groups records by:

```text
interaction_month
churn_status
```

Calculates the number of records and interaction metrics for each month and churn status.

### Output Mode

Both queries use:

```python
.outputMode("complete")
```

This mode outputs the complete aggregated result table whenever a new streaming batch updates the aggregation.

### Output Destination

The current implementation uses the console sink:

```python
.format("console")
```

The results are displayed in the terminal.

They are prepared for the next database integration stage, but database writing is not implemented in this module yet.

---

## 10. Common Problems on Other Machines

### Problem 1: Java is not recognized

Error:

```text
'java' is not recognized as an internal or external command
```

Solution:

- Install a compatible JDK.
- Configure `JAVA_HOME`.
- Add the JDK `bin` directory to the system `PATH`.
- Restart the terminal.

### Problem 2: Hadoop Home is not configured

Error:

```text
HADOOP_HOME and hadoop.home.dir are unset
```

Solution:

Configure `HADOOP_HOME` and the related Windows Hadoop utilities as explained in Section 7.

### Problem 3: NativeIO Windows Error

Error:

```text
NativeIO$Windows.access0
```

Possible cause:

Spark cannot load the required Hadoop native Windows library.

Solution:

- Verify that `hadoop.dll` exists.
- Verify that `winutils.exe` exists.
- Verify `HADOOP_HOME`.
- Verify `JAVA_TOOL_OPTIONS` points to the Hadoop `bin` directory.
- Make sure the Hadoop binaries are compatible with the Hadoop runtime used by Spark.

### Problem 4: Kafka Connection Failure

Possible error:

```text
Connection to localhost:9092 could not be established
```

Solution:

- Start the Kafka broker.
- Verify the broker's advertised listener.
- Make sure the Kafka topic `churn_clean` exists.
- Confirm that the application uses the correct Kafka address.

### Problem 5: Kafka Connector Not Found

Error:

```text
Failed to find data source: kafka
```

Solution:

Make sure the Spark Kafka connector version matches the Spark and Scala versions used by the project.

This project uses:

```text
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3
```

The first execution may require an internet connection to download dependencies.

### Problem 6: Port 4040 Already in Use

Warning:

```text
Service 'SparkUI' could not bind on port 4040.
Attempting port 4041.
```

This usually means another Spark application is using port 4040.

Spark automatically tries another port. This warning does not necessarily indicate a failure.

### Problem 7: Distinct Aggregations Not Supported

Error:

```text
Distinct aggregations are not supported on streaming DataFrames/Datasets
```

Cause:

The current streaming aggregation does not support `countDistinct()` in this configuration.

Solution:

Use a supported aggregation such as:

```python
count("*")
```

Remember that this counts records, not unique customers.

---

## 11. Important Data Limitations

The current incoming schema does not provide a dedicated customer service calls field.

Instead, the analysis uses:

```text
numAdminTickets
numTechTickets
```

as a proxy for customer interactions.

Also:

- `event_time` represents the record's event/ingestion timestamp in the current pipeline, not necessarily the actual time when an individual ticket was created.
- Repeated customer snapshots may cause cumulative ticket values to be counted more than once.
- `total_records` represents records, not distinct customers.

Therefore, the results should be interpreted as interaction-related ticket metrics from the available customer records, not as verified counts of individual customer service calls.

For accurate customer service call analysis over time, the upstream data should provide individual interaction records with customer IDs and actual interaction timestamps.

---

## 12. Responsibilities and Integration

This module is the responsibility of **Member 6 – Customer Interaction Analysis**.

It receives:

- `spark_consumer.py` from Member 3.
- The prepared Spark DataFrame containing customer data.

It produces:

- `interaction_analysis.py`
- Interaction analysis results.
- Aggregated results ready for the database integration stage.

**Member 7** is responsible for receiving these results and storing them in the project's database.

---

## 13. Notes for Developers

- Do not create another Kafka consumer if Member 3's consumer is available.
- Keep the Spark schema consistent with Member 3's implementation.
- Keep separate checkpoint locations for independent streaming queries.
- Do not delete checkpoint directories while a streaming query is running.
- Coordinate the final output schema with Member 7 before implementing database storage.

