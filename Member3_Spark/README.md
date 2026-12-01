Step 1: Start Kafka Server

Command:

.\bin\windows\kafka-server-start.bat .\config\server.properties

Purpose:

Starts the Kafka Server to receive and send data between different project components.

Step 2: List All Kafka Topics

Command:

.\bin\windows\kafka-topics.bat --list --bootstrap-server localhost:9092

Purpose:

Displays all existing Kafka Topics, such as:

churn_raw

churn_clean

Step 3: Read Raw Data

Command:

D:\kafka\bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic churn_raw --from-beginning

Purpose:

Reads and displays the raw customer data sent by Member 1 through the churn_raw Kafka Topic.

Step 4: Read Clean Data

Command:

D:\kafka\bin\windows\kafka-console-consumer.bat --bootstrap-server localhost:9092 --topic churn_clean --from-beginning

Purpose:

Reads and displays the customer data after processing and cleaning by NiFi (Member 2) through the churn_clean Kafka Topic.

Step 5: Run Spark Consumer – Member 3

Command:

spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.2.1 spark_consumer.py

Purpose:

Starts Apache Spark to:

Read cleaned data from the Kafka Topic churn_clean.

Convert incoming JSON messages into a Spark DataFrame.

Prepare the processed data for further analysis by Members 4, 5, and 6