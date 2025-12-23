# Fraud Detection Data Pipeline

A real-time fraud detection system built with Apache Flink and Apache Kafka that analyzes transaction data streams and detects suspicious patterns such as sudden location jumps and high amount spikes.

## Overview

This project implements a streaming data pipeline that:
- Consumes transaction data from Kafka
- Processes transactions in real-time using Apache Flink
- Detects fraudulent patterns using custom detectors
- Generates alerts for suspicious activities

## Features

### Fraud Detection Rules

1. **Sudden Location Jump Detection**
   - Detects if a user makes transactions from locations that are more than 500km apart
   - Uses the Haversine formula to calculate distance between geographic coordinates
   - Maintains state per user to track previous transaction locations

2. **High Amount Spike Detection**
   - Flags transactions that are 3x higher than the user's previous transaction amount
   - Also flags transactions exceeding 10,000 units
   - Maintains state per user to track transaction history

## Architecture

```
CSV Data → Kafka Producer → Kafka Topic (fraud-det) → Flink Stream Processor → Fraud Alerts
```

- **Data Source**: `synthetic_fraud_data.csv` containing transaction records
- **Message Queue**: Apache Kafka topic `fraud-det`
- **Stream Processing**: Apache Flink with custom fraud detection logic
- **Output**: Real-time fraud alerts printed to console

## Prerequisites

- Python 3.7+
- Apache Kafka (2.8.0+)
- Apache Flink (1.14.0+)
- Java 8 or 11 (required for Flink)


## Setup Instructions

### 1. Start Zookeeper

```bash
# Windows
bin\windows\zookeeper-server-start.bat config\zookeeper.properties

# Linux/Mac
bin/zookeeper-server-start.sh config/zookeeper.properties
```

### 2. Start Kafka Server

```bash
# Windows
bin\windows\kafka-server-start.bat config\server.properties

# Linux/Mac
bin/kafka-server-start.sh config/server.properties
```

### 3. Create Kafka Topic

```bash
# Windows
bin\windows\kafka-topics.bat --create --topic fraud-det --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Linux/Mac
bin/kafka-topics.sh --create --topic fraud-det --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### 4. Start Flink Cluster

```bash
# Linux/Mac
./bin/start-cluster.sh

# Windows (navigate to Flink bin directory)
start-cluster.bat
```

## Usage

### Step 1: Run the Kafka Producer

This will read the CSV file and send transactions to Kafka at a rate of 1 record per second:

```bash
python producer.py
```

### Step 2: Run the Flink Fraud Detection Job

```bash
# Using Flink CLI
flink run -py fraudDetection.py
```

Alternatively, you can submit the job through Flink's Web UI (default: http://localhost:8081)

### Step 3: Monitor Alerts

Fraud alerts will be printed to the console and can also be viewed in Flink's task manager logs:

```bash
# View logs
cd flink/log
tail -f flink-*-taskexecutor-0-*.out
```

## Flink Management Commands

```bash
# List running jobs
./bin/flink list

# Cancel a job
./bin/flink cancel <job_id>

# Stop Flink cluster
./bin/stop-cluster.sh
```

## Data Schema

### Input Transaction Schema

- `user_id` (String): Unique identifier for the user
- `latitude` (Double): Transaction location latitude
- `longitude` (Double): Transaction location longitude
- `amount` (Double): Transaction amount
- `timestamp` (Long): Unix timestamp in milliseconds
- `location` (String): Location name
- `merchant` (String): Merchant name
- `txn_type` (String): Transaction type (transfer, purchase, deposit, withdrawal)

### Output Alert Schema

- `user_id` (String): User who triggered the alert
- `alert_type` (String): Type of fraud detected (`SuddenLocationJump` or `HighAmountSpike`)
- `event_time` (Long): Timestamp of the suspicious transaction



## How It Works

1. **Producer**: Reads transaction records from `synthetic_fraud_data.csv` and publishes them to Kafka topic `fraud-det` at 1-second intervals.

2. **Flink Job**: 
   - Consumes messages from Kafka
   - Partitions the stream by `user_id` to maintain per-user state
   - Applies two fraud detection functions in parallel:
     - `SuddenLocationJumpDetector`: Tracks previous location and calculates distance using Haversine formula
     - `HighAmountSpikeDetector`: Tracks previous transaction amount and detects spikes
   - Merges alert streams and prints results

3. **State Management**: Each detector uses Flink's ValueState to maintain per-user history, allowing detection of patterns across multiple transactions.

## Customization

### Adjust Detection Thresholds

In `fraudDetection.py`, you can modify:

- **Location jump threshold**: Change `500.0` in line 64 to adjust the distance threshold (in kilometers)
- **Amount spike multiplier**: Change `3` in line 83 to adjust the multiplier threshold
- **Absolute amount threshold**: Change `10000` in line 83 to adjust the absolute amount threshold

