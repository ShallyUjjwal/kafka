# ⚡ Real-Time Data Streaming Pipeline using Apache Kafka and Azure Databricks

An end-to-end real-time data engineering project built using **Python, Apache Kafka, Docker, Azure Databricks, Delta Lake, and Databricks AI/BI Dashboards with Genie**.

This project demonstrates how to build a real-time event streaming pipeline that generates customer events, processes and validates incoming messages, stores processed data in Databricks, and transforms them into actionable business insights through interactive dashboards and natural-language analytics.

---

## 📌 Project Overview

The project implements a real-time streaming architecture in which customer events are continuously generated, published to Kafka topics, processed by Python consumers, and stored in Azure Databricks for analytics.

The solution follows a streaming data pipeline architecture:

### Pipeline Architecture

```text
       Python Event Producer
                |
                v
         Apache Kafka
           raw_events
                |
                v
       Python Stream Processor
       (Validation & Filtering)
                |
                v
         Apache Kafka
       processed_events
                |
                v
       Python Databricks Consumer
                |
                v
        Azure Databricks
                |
                v
           Delta Lake
                |
                v
        SQL Analytics Layer
                |
          +-----+------+
          |            |
          v            v
      AI/BI          Genie
     Dashboard    Conversational
                   Analytics
```

---

## 🛠️ Technologies Used

| Technology | Purpose |
|---|---|
| Python | Event generation and stream processing |
| Apache Kafka | Real-time event streaming and messaging |
| Docker & Docker Compose | Containerization and local Kafka environment |
| Kafka UI | Monitoring Kafka brokers and topics |
| Azure Databricks | Data storage and analytics |
| Delta Lake | Reliable analytical data storage |
| Databricks SQL | Querying and aggregating streaming data |
| AI/BI Dashboards | Interactive data visualization |
| Databricks Genie | Natural-language data exploration |

