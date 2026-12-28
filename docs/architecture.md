

\# VIRELQ System Architecture

\## Energy Intelligence \& Solar Monitoring Platform



\*\*Project Type:\*\* Individual Academic Project  

\*\*Developer:\*\* Areeba Sattar  

\*\*Technology Stack:\*\* Python, FastAPI, React, TypeScript, PostgreSQL, RabbitMQ, Redis, Prometheus, Grafana and Docker.



\---



\## 1. Introduction



VIRELQ is a distributed Energy Intelligence and Solar Monitoring Platform designed to collect, process, store and visualize energy consumption, solar generation and weather information.



The system uses a distributed data processing architecture in which data is collected from external APIs and simulated CSV telemetry, processed through RabbitMQ and multiple workers, and stored in PostgreSQL.



The platform provides REST APIs, real-time event notifications and monitoring dashboards.



\## 2. System Architecture Diagram



```mermaid

flowchart TB

&#x20;   subgraph DS\["DATA SOURCES"]

&#x20;       CSV\["Simulated Energy Meter and Solar Inverter CSV"]

&#x20;       PVGIS\["PVGIS API"]

&#x20;       OPEN\["Open-Meteo API"]

&#x20;   end



&#x20;   subgraph ING\["INGESTION LAYER"]

&#x20;       COL\["Python Ingestion Service"]

&#x20;       RAW\["Raw JSON Staging"]

&#x20;       META\["Batch Metadata Registration"]

&#x20;   end



&#x20;   subgraph MQ\["MESSAGE PROCESSING LAYER"]

&#x20;       MAIN\["RabbitMQ Main Queue"]

&#x20;       W1\["Worker 1"]

&#x20;       W2\["Worker 2"]

&#x20;       W3\["Worker 3"]

&#x20;       RETRY\["Retry Queue"]

&#x20;       DLQ\["Dead Letter Queue"]

&#x20;   end



&#x20;   subgraph DBL\["DATABASE LAYER"]

&#x20;       DB\[("PostgreSQL Database")]

&#x20;       E\["energy\_readings"]

&#x20;       S\["solar\_readings"]

&#x20;       W\["weather\_readings"]

&#x20;       SR\["solar\_reference"]

&#x20;       PB\["processed\_batches"]

&#x20;   end



&#x20;   subgraph APP\["APPLICATION AND LIVE DELIVERY"]

&#x20;       API\["FastAPI REST API"]

&#x20;       REDIS\["Redis Pub/Sub"]

&#x20;       WS\["FastAPI WebSocket"]

&#x20;       FRONT\["React + TypeScript Dashboard"]

&#x20;   end



&#x20;   subgraph MON\["MONITORING LAYER"]

&#x20;       PROM\["Prometheus"]

&#x20;       GRAF\["Grafana Dashboard"]

&#x20;   end



&#x20;   CSV --> COL

&#x20;   PVGIS --> COL

&#x20;   OPEN --> COL



&#x20;   COL --> RAW

&#x20;   RAW --> META

&#x20;   META --> MAIN



&#x20;   MAIN --> W1

&#x20;   MAIN --> W2

&#x20;   MAIN --> W3



&#x20;   W1 --> DB

&#x20;   W2 --> DB

&#x20;   W3 --> DB



&#x20;   W1 --> RETRY

&#x20;   W2 --> RETRY

&#x20;   W3 --> RETRY



&#x20;   RETRY --> MAIN

&#x20;   RETRY --> DLQ



&#x20;   DB --> E

&#x20;   DB --> S

&#x20;   DB --> W

&#x20;   DB --> SR

&#x20;   DB --> PB



&#x20;   DB --> API

&#x20;   API --> FRONT



&#x20;   W1 --> REDIS

&#x20;   W2 --> REDIS

&#x20;   W3 --> REDIS



&#x20;   REDIS --> WS

&#x20;   WS --> FRONT



&#x20;   PROM --> GRAF

&#x20;   W1 -. Metrics .-> PROM

&#x20;   W2 -. Metrics .-> PROM

&#x20;   W3 -. Metrics .-> PROM

&#x20;   MAIN -. Queue Metrics .-> PROM

```



\## 3. Architecture Components



\### 3.1 Data Sources



The platform uses three main data sources:



\*\*CSV Telemetry\*\*

\- Simulated energy meter records.

\- Simulated solar inverter records.

\- Contains timestamps, IDs, power, energy and status information.



\*\*PVGIS API\*\*

\- Provides historical solar reference data.

\- Contains hourly solar power and irradiance information.

\- Uses a historical Lahore solar configuration.



\*\*Open-Meteo API\*\*

\- Provides hourly weather information.

\- Includes temperature, humidity, cloud cover, radiation and wind speed.



\### 3.2 Ingestion Layer



The ingestion layer collects data from external APIs and CSV files.



Main responsibilities:

\- Collect data from different sources.

\- Preserve original data in raw staging.

\- Generate unique batch IDs.

\- Register batch metadata in PostgreSQL.

\- Publish batch messages to RabbitMQ.



\### 3.3 Message Queue Layer



RabbitMQ manages asynchronous communication between ingestion and processing services.



Main queues:



\*\*Main Queue\*\*

\- Receives incoming batch messages.

\- Distributes work among available workers.



\*\*Retry Queue\*\*

\- Temporarily holds failed messages.

\- Supports delayed redelivery.



\*\*Dead Letter Queue\*\*

\- Stores messages that exceed the maximum retry attempts.

\- Helps identify and investigate failed batches.



\### 3.4 Worker Processing Layer



The platform uses three independent worker replicas.



Each worker performs:

\- Batch retrieval.

\- File reading and decoding.

\- Schema validation.

\- Data cleaning.

\- Timestamp standardization.

\- Data transformation.

\- Duplicate prevention.

\- Database insertion.

\- Batch status updates.



Workers can operate independently and process messages concurrently.



\### 3.5 Database Layer



PostgreSQL is used for persistent storage.



The platform contains five main tables:



| Table | Purpose |

|---|---|

| energy\_readings | Stores energy meter readings |

| solar\_readings | Stores solar inverter readings |

| weather\_readings | Stores weather observations |

| solar\_reference | Stores historical PVGIS reference data |

| processed\_batches | Tracks batch processing information |



Database conflict handling prevents duplicate records during replay.



\### 3.6 Backend API Layer



FastAPI provides communication between the database and frontend.



Main REST endpoints:



| Endpoint | Purpose |

|---|---|

| `/` | API information |

| `/health` | Service health |

| `/api/overview` | Overall energy information |

| `/api/energy` | Energy readings |

| `/api/solar` | Solar readings |

| `/api/weather` | Weather information |

| `/api/pipeline` | Pipeline status |

| `/ws/events` | Real-time batch events |



\### 3.7 Real-Time Communication



Redis Pub/Sub is used to broadcast batch processing events.



The Redis channel is:



`virelq:batch\_events`



Workers publish events such as:

\- `batch.processing`

\- `batch.done`

\- `batch.failed`



FastAPI WebSockets receive these events and deliver them to the React frontend.



The frontend refreshes dashboard data when a batch event is received.



\### 3.8 Frontend Dashboard



The frontend is developed using React, TypeScript and Vite.



It contains five main sections:



1\. Overview

2\. Energy Intelligence

3\. Solar Monitoring

4\. Pipeline Health

5\. Alerts



The dashboard displays energy information, solar performance, weather context and pipeline status.



\### 3.9 Monitoring Layer



Prometheus collects application and infrastructure metrics.



Grafana displays monitoring information through dashboards.



Important metrics include:

\- `batches\_processed\_total`

\- `batches\_failed\_total`

\- `batch\_processing\_seconds`

\- `rows\_written\_total`

\- `worker\_busy`



Monitoring helps observe processing activity, failures, queue status and worker health.



\---



\## 4. Complete Data Processing Workflow



1\. Data is collected from CSV files and external APIs.

2\. Original data is saved in raw staging.

3\. Batch metadata is registered in PostgreSQL.

4\. Batch messages are published to RabbitMQ.

5\. Available workers consume incoming messages.

6\. Workers validate, clean and transform records.

7\. Processed records are saved in PostgreSQL.

8\. Redis Pub/Sub broadcasts batch events.

9\. FastAPI provides REST data and WebSocket communication.

10\. React displays the information on the dashboard.

11\. Prometheus and Grafana monitor system performance.



\---



\## 5. Fault Tolerance and Reliability



VIRELQ includes the following reliability mechanisms:



\- Multiple independent worker replicas.

\- Durable RabbitMQ queues.

\- Persistent message delivery.

\- Delayed retry mechanism.

\- Dead Letter Queue handling.

\- Maximum three processing attempts.

\- Duplicate prevention using database conflict handling.

\- Batch status tracking.

\- Pending batch recovery.

\- RabbitMQ connection retry handling.

\- Docker container restart policies.



These mechanisms improve system reliability and help prevent data loss and duplicate records.



\---



\## 6. Security and Data Handling



The platform uses environment variables for application configuration and service credentials.



Additional data-handling practices include:



\- Database-based persistent storage.

\- Separate ingestion and processing services.

\- Raw data staging.

\- Batch-level tracking.

\- Controlled API communication.

\- Docker-based service isolation.



Physical utility control and direct physical meter integration are outside the current prototype scope.



\---



\## 7. Deployment Architecture



The platform uses Docker Compose to run its services.



Main containers include:



\- PostgreSQL

\- RabbitMQ

\- Redis

\- Ingestion Service

\- Worker Replicas

\- FastAPI

\- React Frontend

\- Prometheus

\- Grafana



This containerized architecture makes the application reproducible and easier to deploy.



\---



\## 8. Verification Results



The following components have been verified:



\- Three worker replicas running.

\- Three active RabbitMQ consumers.

\- Successful RabbitMQ connection recovery.

\- RabbitMQ retry and DLQ handling.

\- Database duplicate prevention.

\- End-to-end batch replay.

\- Redis Pub/Sub event publishing.

\- FastAPI WebSocket connection.

\- Successful frontend event reception.

\- PostgreSQL data verification.

\- Prometheus and Grafana monitoring.



\### Current Database Snapshot



| Database Table | Current Records |

|---|---:|

| energy\_readings | 19 |

| solar\_readings | 14 |

| weather\_readings | 192 |

| solar\_reference | 8,760 |

| processed\_batches | 51 |



\### Batch Status



| Status | Total |

|---|---:|

| Completed | 48 |

| Failed | 3 |



The failed batches were investigated. The available PVGIS and weather datasets remain stored in their respective database tables. The failed batch records were not manually deleted or modified.



\### WebSocket Verification



A controlled Redis test event was published successfully.



The event was received through the following communication path:



`Redis Pub/Sub → FastAPI WebSocket → React Frontend`



The frontend successfully logged the received event.



\---



\## 9. Project Scope and Limitations



VIRELQ is an academic prototype for energy intelligence and solar monitoring.



The current implementation uses:

\- External weather API data.

\- Historical PVGIS solar reference data.

\- Simulated energy meter CSV records.

\- Simulated solar inverter CSV records.



The platform does not claim direct physical connection to actual electricity meters or solar inverters.



Utility control actions are outside the current project scope.



\---



\## 10. Conclusion



VIRELQ demonstrates a distributed energy data processing and monitoring platform.



It integrates external APIs, simulated telemetry, asynchronous message processing, multiple workers, PostgreSQL storage, Redis Pub/Sub, FastAPI WebSockets and a React dashboard.



The platform also demonstrates reliability through retries, Dead Letter Queue handling, duplicate prevention and monitoring.



The final result is a containerized, solar-focused energy intelligence prototype that provides data processing, persistent storage, analytics and real-time dashboard notifications.



\---



\*\*VIRELQ — Energy Intelligence \& Solar Monitoring Platform\*\*



Individual Academic Project



