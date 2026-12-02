# Member 5 -- Customer Behavior Analysis

> **Project:** Real-Time Customer Churn Analytics\
> **Module:** Member 5 -- Customer Behavior Analysis\
> **Main script:** `behavior_analysis.py`

------------------------------------------------------------------------

## 1. Overview

Member 5 analyzes customer behavior from the incoming Spark customer
stream and calculates churn statistics across three areas:

1.  **Subscription Behavior**
2.  **Payment Behavior**
3.  **Service Usage Behavior**

The results are displayed in the terminal and exported into three
separate CSV files. These files are prepared for Member 7 to read and
store in the project database.

## 2. Input Data

The analysis reads the customer stream through:

``` python
from spark_consumer import create_customer_stream
```

The function is imported from the `Member3_Spark` folder.

### Source columns used

  -----------------------------------------------------------------------
  Column                              Purpose
  ----------------------------------- -----------------------------------
  `customerID`                        Identifies customers, filters
                                      missing IDs, and checks duplicates

  `Churn`                             Identifies churn status and creates
                                      the churn flag

  `tenure`                            Groups customers by subscription
                                      duration

  `Contract`                          Analyzes churn by contract type

  `PaymentMethod`                     Analyzes churn by payment method

  `MonthlyCharges`                    Groups customers by monthly charges
                                      and calculates average charges

  `TotalCharges`                      Calculates average total charges by
                                      churn status

  `PhoneService`                      Analyzes phone service usage

  `MultipleLines`                     Analyzes multiple-line usage

  `InternetService`                   Analyzes internet service type

  `OnlineSecurity`                    Analyzes online security usage

  `OnlineBackup`                      Analyzes online backup usage

  `DeviceProtection`                  Analyzes device protection usage

  `TechSupport`                       Analyzes technical support usage

  `StreamingTV`                       Analyzes TV streaming usage

  `StreamingMovies`                   Analyzes movie streaming usage
  -----------------------------------------------------------------------

### Data preparation

Before analysis, records without `customerID` or `Churn` are filtered
out.

A derived column named `churn_flag` is created:

-   `Churn = Yes` → `churn_flag = 1`
-   Other non-null churn values → `churn_flag = 0`

`churn_flag` is an internal processing column. It is not included in the
CSV output.

## 3. Analysis Details

### A. Subscription Behavior

Analyzes churn according to:

-   **Tenure:** customers are grouped into:
    -   `0-12 Months`
    -   `13-24 Months`
    -   `25-48 Months`
    -   `49+ Months`
-   **Contract:** churn is analyzed for each contract type.

### B. Payment Behavior

Analyzes churn according to:

-   **Payment Method:** groups customers by `PaymentMethod`.
-   **Monthly Charges:** customers are grouped into:
    -   `Low Charges`: less than 35
    -   `Medium Charges`: from 35 to less than 70
    -   `High Charges`: 70 or more

The terminal also displays average `MonthlyCharges` and `TotalCharges`
for each `Churn` status. These two averages are **not currently
exported** to the three CSV files.

### C. Service Usage Behavior

Analyzes churn separately for each of these nine service columns:

1.  `PhoneService`
2.  `MultipleLines`
3.  `InternetService`
4.  `OnlineSecurity`
5.  `OnlineBackup`
6.  `DeviceProtection`
7.  `TechSupport`
8.  `StreamingTV`
9.  `StreamingMovies`

## 4. Churn Rate Calculation

The churn rate is calculated as:

\[ `\text{Churn Rate}`{=tex} =
`\frac{\text{Churned Customers}}{\text{Total Customers}}`{=tex}
`\times 100`{=tex} \]

The value is rounded to two decimal places.

-   **CSV output:** stored as a numeric value, for example `48.22`.
-   **Terminal output:** displayed with a percent sign, for example
    `48.22%`.

The percent sign is intentionally not stored in the CSV so Member 7 can
use the value as a number in the database and in later calculations.

## 5. Output Files

The script creates the `output` folder automatically if it does not
already exist.

``` text
Member5/
│
├── behavior_analysis.py
│
├── output/
│   ├── subscription_behavior_results.csv
│   ├── payment_behavior_results.csv
│   └── service_usage_behavior_results.csv
│
└── checkpoints/
    └── member5/
```

### File contents

  --------------------------------------------------------------------------
  CSV file                               Data included
  -------------------------------------- -----------------------------------
  `subscription_behavior_results.csv`    Tenure and Contract results

  `payment_behavior_results.csv`         PaymentMethod and MonthlyCharges
                                         results

  `service_usage_behavior_results.csv`   Results for the nine service
                                         columns
  --------------------------------------------------------------------------

### CSV output columns

All three files use the same columns and column order:

  -----------------------------------------------------------------------
  Column                              Description
  ----------------------------------- -----------------------------------
  `member_id`                         Identifies the project member who
                                      generated the analysis; value is
                                      `5`

  `analysis_type`                     `Subscription`, `Payment`, or
                                      `Service Usage`

  `dimension`                         Name of the analyzed dimension

  `category`                          Category within that dimension

  `total_customers`                   Number of records in the category

  `churned_customers`                 Number of churned records in the
                                      category

  `churn_rate`                        Numeric churn percentage, rounded
                                      to two decimals

  `batch_id`                          Spark micro-batch ID

  `processed_at`                      Timestamp when the results were
                                      processed
  -----------------------------------------------------------------------

**Important:** `customerID` is used as an input identifier, but it is
not an output column. Each output row represents an aggregated category,
which may contain many customers. `member_id` identifies Member 5; it is
not a customer identifier.

## 6. How to Run Member 5

### Step 1 -- Check the project structure

Make sure the project contains:

-   `Member5/behavior_analysis.py`
-   `Member3_Spark/spark_consumer.py`

The script imports `create_customer_stream` from Member 3.

### Step 2 -- Start the required upstream components

Make sure the Kafka and upstream producer/processing components required
by the project are running and sending customer records to the stream
consumed by `create_customer_stream`.

Member 5 will wait for incoming streaming data if no records have
arrived yet.

### Step 3 -- Open the Member 5 terminal

Open CMD or a terminal in the `Member5` directory.

### Step 4 -- Run the script

``` bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1 behavior_analysis.py
```

### Step 5 -- Check the results

The analysis appears in the terminal. After a batch is processed, the
script prints the paths of the CSV files it updated.

Open the `Member5/output/` folder and check that the three CSV files
have been created and contain rows.

## 6. Notes for Member 7 -- Database Integration

Member 7 can read the three CSV files separately and insert their rows
into the database.

Suggested integration approach:

1.  Read each CSV file.
2.  Validate that the expected columns exist.
3.  Map the CSV columns to the database table columns.
4.  Store `churn_rate` as a numeric database type, such as `DOUBLE` or
    an appropriately sized `DECIMAL`, not as text containing `%`.
5.  Preserve `analysis_type`, `dimension`, and `category` so the origin
    and meaning of each result remain clear.
6.  Use `batch_id` and `processed_at` for traceability.
