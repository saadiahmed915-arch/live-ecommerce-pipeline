# Live E-Commerce Data Pipeline

A streaming data pipeline built on AWS that processes 300,000 e-commerce orders end to end, following the medallion architecture (bronze, silver, gold).

## Architecture

Kafka (orders-stream) -> Python consumer -> S3 bronze (JSON)
-> AWS Glue PySpark job -> S3 silver (Parquet, date-partitioned)
-> Athena SQL -> gold city-wise sales table

Live order lookup: API Gateway -> Lambda -> DynamoDB

## What it does

- Producer sends 300,000 orders (plus 150 deliberate duplicates) to a Kafka topic with 3 partitions
- Consumer saves orders to S3 bronze in batches of 10,000 JSON files, committing offsets only after a successful save
- Glue PySpark job cleans the data: removes duplicates, standardizes city names, drops null/invalid rows, adds order_type, writes Parquet partitioned by year/month/day
- Silver layer verified at 299,700 rows in Athena
- Gold layer: city-wise total orders and sales (Hyderabad highest with 119,900 orders)
- DynamoDB holds 1,000 orders for live lookup by order_id through Lambda and API Gateway

## Tech stack

Apache Kafka (Docker), Python, AWS S3, AWS Glue, PySpark, Amazon Athena, DynamoDB, Lambda, API Gateway

## Key learnings

- Bronze keeps raw JSON so data can be rebuilt; silver Parquet makes queries faster and cheaper
- Athena charges by data scanned, so Parquet plus partitioning cuts cost
- DynamoDB is for single-record live lookup, Athena is for reporting on large data