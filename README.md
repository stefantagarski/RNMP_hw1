# Apache Flink + Kafka Stream Processing - Homework Documentation

## Project Overview
This project implements a real-time stream processing application using Apache Flink to process sensor data from Apache Kafka. The system reads sensor measurements from a Kafka topic, applies windowed aggregations, and outputs results to separate Kafka topics.

---

## Architecture

```
Producer (Python) → Kafka (sensors topic) → Flink Processor → Kafka (result1 & result2 topics) → Consumers (Python)
```

**Components:**
- **Producer**: Python script generating random sensor data (keys: A, B, C, D with random values 0-1000)
- **Kafka**: Message broker with 3 topics (sensors, result1, result2)
- **Flink Application**: Stream processor with 10-second tumbling windows using Processing Time
- **Consumers**: Python scripts for reading and displaying results

---

## System Requirements

- **Java**: JDK 11 or 21
- **Maven**: 3.6+
- **Python**: 3.8+
- **Docker**: For running Kafka and Zookeeper
- **Python Libraries**: kafka-python==2.0.2

---

## Implementation Details

### Task 1: Message Count per Window
- **Window Type**: 10-second Tumbling Processing Time Windows
- **Aggregation**: Count messages per key per window
- **Output Format**: 
  ```json
  {"key":"A","window_start":1764511600000,"window_end":1764511610000,"count":8}
  ```
- **Output Topic**: `result1`

### Task 2: Statistical Aggregations per Window
- **Window Type**: 10-second Tumbling Processing Time Windows
- **Aggregation**: Min, Max, Average, Count per key per window
- **Output Format**:
  ```json
  {"key":"B","window_start":1764511600000,"window_end":1764511610000,"min_value":50,"count":12,"average":450.5,"max_value":900}
  ```
- **Output Topic**: `result2`

### Key Technical Decisions

1. **Processing Time vs Event Time**: Used Processing Time for simplicity and guaranteed window closure
2. **Tumbling Windows**: Non-overlapping 10-second windows for distinct time periods
3. **Rebalance Operator**: Added `.rebalance()` to prevent operator chaining issues between parallel pipelines
4. **Lombok**: Used for cleaner POJO definitions (eliminates boilerplate getters/setters)

---

## Setup and Execution

### 1. Start Kafka and Zookeeper
```bash
cd ~/FINKI/RNMP_homework1
docker-compose up -d
sleep 15  # Wait for Kafka to be ready
```

### 2. Setup Python Environment
```bash
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

### 3. Build Flink Application
```bash
mvn clean package
```

### 4. Start Producer
```bash
python3 produce_messages.py
```

### 5. Start Flink Application
```bash
java -jar target/flink-kafka-processor-1.0-SNAPSHOT.jar
```

### 6. Consume Result1
```bash
python3 consume_messages.py result1
```

### 7. Consume Result2
```bash
python3 consume_messages.py result2
```

---

## Expected Output

**Producer Output:**
```
{"key": "A", "value": 523, "timestamp": 1764511345123}
{"key": "C", "value": 789, "timestamp": 1764511346456}
```

**Flink Console Output:**
```
Result1:> Result1(key=A, windowStart=1764511340000, windowEnd=1764511350000, count=5)
Result2:> Result2(key=B, windowStart=1764511340000, windowEnd=1764511350000, minValue=100, count=3, average=450.5, maxValue=800)
```

**Consumer Output (result1):**
```
Received: {"key":"A","window_start":1764511340000,"window_end":1764511350000,"count":5}
```

**Consumer Output (result2):**
```
Received: {"key":"B","window_start":1764511340000,"window_end":1764511350000,"min_value":100,"count":3,"average":450.5,"max_value":800}
```

---

## Technologies Used

- **Apache Flink 1.18.0**: Stream processing engine
- **Apache Kafka 7.5.0**: Distributed message broker
- **Java 11**: Primary programming language
- **Python 3**: For data generation and consumption
- **Docker**: For containerized Kafka/Zookeeper
- **Maven**: Build and dependency management
- **Lombok**: Code generation for POJOs

---

**Author**: Stefan Tagarski - 221184
**Course**: FINKI - RNMP (Рударење на Масивни Податоци - Mining Massive Datasets)  
