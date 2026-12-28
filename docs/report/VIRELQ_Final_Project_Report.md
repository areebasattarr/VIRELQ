

\# VIRELQ

\## ENERGY INTELLIGENCE \& SOLAR MONITORING PLATFORM



\### FINAL PROJECT REPORT



\*\*Submitted By:\*\* Areeba Sattar  

\*\*Registration Number:\*\* 2025-AI-124  

\*\*Section:\*\* C — Artificial Intelligence  

\*\*Submitted To:\*\* Sir Shaban Shatti  

\*\*Project Type:\*\* Individual Academic Project  

\*\*Institution:\*\* University of Lahore  



\---



\# ABSTRACT



VIRELQ is an Energy Intelligence and Solar Monitoring Platform developed to collect, process, store and visualize energy consumption, solar generation and weather information.



The system uses external APIs and simulated CSV telemetry to collect data. A distributed data processing pipeline is developed using Python, RabbitMQ and multiple independent workers. PostgreSQL is used for persistent data storage, while FastAPI provides REST APIs and Redis Pub/Sub supports real-time event communication through WebSockets.



The frontend dashboard is developed using React and TypeScript. Prometheus and Grafana are used for monitoring application and worker performance.



The platform demonstrates important data engineering concepts, including asynchronous processing, data validation, duplicate prevention, retry handling, dead-letter queues and real-time communication.



VIRELQ provides a reproducible and containerized prototype for energy monitoring and solar analytics.



\---



\# CHAPTER 1: INTRODUCTION



\## 1.1 Background



Energy monitoring is important for understanding electricity consumption, solar generation and overall energy performance.



Industrial and commercial facilities need reliable information about energy usage and renewable energy generation. Solar monitoring also requires supporting information such as weather conditions and historical solar performance.



VIRELQ is developed to demonstrate how different energy-related data sources can be integrated into a single monitoring platform.



\## 1.2 Project Overview



VIRELQ collects energy, solar and weather data from multiple sources.



The collected data is processed through an asynchronous pipeline and stored in a PostgreSQL database.



The platform provides a dashboard where users can view energy information, solar monitoring data, weather context and processing pipeline status.



The project uses simulated energy meter and solar inverter telemetry rather than direct physical hardware integration.



\## 1.3 Problem Statement



Energy-related information may come from different sources and formats. Processing this information separately makes centralized monitoring and analysis difficult.



A system is required to collect data from multiple sources, validate and transform records, store them reliably and provide meaningful visual information.



VIRELQ addresses this problem through a distributed data processing and monitoring architecture.



\## 1.4 Project Objectives



The main objectives are:



1\. Collect weather and historical solar data from external APIs.

2\. Process simulated energy meter and inverter CSV records.

3\. Develop a distributed ingestion and processing pipeline.

4\. Preserve original incoming data in raw staging.

5\. Use RabbitMQ for asynchronous batch communication.

6\. Process batches through multiple independent workers.

7\. Validate, clean and transform incoming records.

8\. Prevent duplicate database records.

9\. Store processed data in PostgreSQL.

10\. Provide REST APIs through FastAPI.

11\. Implement real-time notifications using Redis Pub/Sub and WebSockets.

12\. Monitor system performance through Prometheus and Grafana.



\## 1.5 Project Scope



The project focuses on energy intelligence and solar monitoring.



The prototype includes:



\- External weather data collection.

\- Historical solar reference data.

\- Simulated energy meter telemetry.

\- Simulated solar inverter telemetry.

\- Distributed batch processing.

\- Database storage.

\- Dashboard visualization.

\- Pipeline monitoring.



Direct physical meter and inverter integration and utility control actions are outside the current project scope.



\---



\# CHAPTER 2: TECHNOLOGY OVERVIEW



\## 2.1 Python



Python is used for ingestion, data processing, validation, transformation and worker implementation.



\## 2.2 FastAPI



FastAPI is used to develop backend REST APIs and WebSocket communication.



It connects the frontend with the backend services and database.



\## 2.3 React and TypeScript



React is used to develop the frontend dashboard.



TypeScript provides structured and type-safe frontend development.



\## 2.4 PostgreSQL



PostgreSQL is the main relational database.



It stores energy readings, solar readings, weather readings, historical solar reference data and batch information.



\## 2.5 RabbitMQ



RabbitMQ is used as a message broker.



It distributes incoming batch messages to independent workers and supports retry and Dead Letter Queue handling.



\## 2.6 Redis



Redis Pub/Sub is used to broadcast batch processing events to the backend WebSocket service.



\## 2.7 Prometheus



Prometheus collects application and infrastructure monitoring metrics.



\## 2.8 Grafana



Grafana displays monitoring information through dashboards.



\## 2.9 Docker and Docker Compose



Docker containerizes the application services.



Docker Compose manages the services and their communication.



\---



\# CHAPTER 3: SYSTEM ARCHITECTURE



\## 3.1 Architecture Overview



VIRELQ follows a distributed data processing architecture.



The architecture separates data collection, message communication, processing, storage, application delivery and monitoring.



The major layers are:



1\. Data Sources

2\. Ingestion Layer

3\. Raw Staging

4\. Message Queue Layer

5\. Worker Processing Layer

6\. Database Layer

7\. Application and Live Delivery Layer

8\. Monitoring Layer



\## 3.2 Data Sources



The system uses three main categories of data sources.



\### A. Open-Meteo API



Provides hourly weather information such as:



\- Temperature

\- Humidity

\- Cloud cover

\- Solar radiation

\- Wind speed



\### B. PVGIS API



Provides historical solar reference information.



The project uses historical Lahore solar data with a 120 kWp demonstration configuration.



The data is used as reference information and is not claimed to be live inverter telemetry.



\### C. CSV Telemetry



CSV files contain simulated energy meter and solar inverter records.



These records represent sample industrial energy data.



\## 3.3 Ingestion Layer



The Python ingestion service collects data from APIs and CSV files.



Its responsibilities include:



\- Collecting incoming data.

\- Creating unique batch IDs.

\- Saving original data in raw staging.

\- Registering batch metadata.

\- Publishing batch messages to RabbitMQ.



\## 3.4 Message Queue Layer



RabbitMQ provides asynchronous communication between ingestion and processing services.



It uses three main queues:



\*\*Main Queue:\*\* Receives incoming batch messages.



\*\*Retry Queue:\*\* Holds failed messages for delayed redelivery.



\*\*Dead Letter Queue:\*\* Stores messages that exceed the maximum retry attempts.



\## 3.5 Worker Processing Layer



The system runs three independent worker replicas.



Workers consume messages from RabbitMQ and perform:



\- File reading.

\- Data validation.

\- Data cleaning.

\- Timestamp standardization.

\- Data transformation.

\- Duplicate prevention.

\- Database insertion.

\- Batch status updates.



\## 3.6 Database Layer



PostgreSQL stores the processed information in five main tables.



\## 3.7 Application Layer



FastAPI provides REST endpoints for accessing stored information.



The React dashboard communicates with the backend to display monitoring and analytics information.



\## 3.8 Real-Time Communication



Redis Pub/Sub broadcasts batch processing events.



FastAPI WebSockets receive these events and deliver them to the frontend.



The frontend receives the events and refreshes dashboard data.



\## 3.9 Monitoring Layer



Prometheus collects metrics from application and infrastructure components.



Grafana provides visual monitoring of worker health, queue activity, processing latency and failures.



\---



\# CHAPTER 4: DATABASE DESIGN



\## 4.1 Database Overview



PostgreSQL is used for persistent storage.



The project contains five main tables.



\## 4.2 Database Tables



\### 1. energy\_readings



Stores energy meter readings.



Main information includes:



\- Meter information

\- Timestamp

\- Energy consumption

\- Grid import/export

\- Reading status



\### 2. solar\_readings



Stores solar inverter measurements.



Main information includes:



\- Inverter information

\- Timestamp

\- Power

\- Energy

\- Irradiance

\- Status



\### 3. weather\_readings



Stores weather observations.



Main information includes:



\- Timestamp

\- Temperature

\- Humidity

\- Cloud cover

\- Irradiance

\- Wind speed



\### 4. solar\_reference



Stores historical PVGIS reference data.



Main information includes:



\- Timestamp

\- PV power

\- Irradiance

\- Temperature

\- Wind speed



\### 5. processed\_batches



Tracks incoming batch processing information.



Main information includes:



\- Batch ID

\- Site ID

\- Creation time

\- Processing time

\- Status

\- Record count



\## 4.3 Duplicate Prevention



Database conflict handling is used to prevent duplicate records.



When the same record is processed again, the database avoids inserting a duplicate where the configured unique constraint applies.



This supports safe batch replay.



\---



\# CHAPTER 5: SYSTEM IMPLEMENTATION



\## 5.1 Data Collection



The ingestion service collects weather, solar reference and simulated CSV data.



Original incoming files are preserved in raw staging.



\## 5.2 Batch Registration



Each incoming batch receives a unique identifier.



Batch metadata is registered in PostgreSQL to track its processing status.



\## 5.3 Asynchronous Processing



Batch metadata is published to RabbitMQ.



Available worker replicas consume messages independently.



This separates ingestion from data processing.



\## 5.4 Data Transformation



Workers read incoming files and transform the records into the required database format.



The processing includes schema validation, timestamp handling, data cleaning and field transformation.



\## 5.5 Database Storage



After successful processing, the records are stored in the appropriate PostgreSQL tables.



Batch status is updated to reflect processing results.



\## 5.6 REST API Implementation



FastAPI provides endpoints for:



\- Service health

\- Overview information

\- Energy readings

\- Solar readings

\- Weather readings

\- Pipeline information



\## 5.7 WebSocket Implementation



The `/ws/events` endpoint provides real-time event communication.



Workers publish processing events through Redis Pub/Sub.



FastAPI forwards the received events to connected frontend clients.



\## 5.8 Frontend Implementation



The React and TypeScript dashboard provides the following sections:



1\. Overview

2\. Energy Intelligence

3\. Solar Monitoring

4\. Pipeline Health

5\. Alerts



\## 5.9 Monitoring Implementation



Prometheus collects metrics and Grafana visualizes system performance.



The monitoring system helps observe worker availability, processing activity, failures and queue information.



\---



\# CHAPTER 6: FAULT TOLERANCE AND RELIABILITY



\## 6.1 Multiple Workers



The platform uses three independent worker replicas.



This allows multiple batches to be processed by different workers.



\## 6.2 Retry Mechanism



Failed messages can be sent to the retry queue for delayed redelivery.



\## 6.3 Dead Letter Queue



Messages that exceed the maximum retry attempts are moved to the Dead Letter Queue.



This allows failed messages to be inspected separately.



\## 6.4 Duplicate Prevention



Database conflict handling prevents duplicate records during repeated processing.



\## 6.5 Worker Reconnection



Workers implement RabbitMQ connection error handling and retry connection attempts after a five-second delay.



\## 6.6 Batch Tracking



The processed\_batches table records batch status and processing information.



This helps monitor successful and failed batches.



\---



\# CHAPTER 7: TESTING AND RESULTS



\## 7.1 Automated Unit Testing



The project README records the following automated test result:



\*\*12 automated tests passed.\*\*



The tests cover:



\- Timestamp parsing.

\- Data transformations.

\- Energy, solar and weather processing.

\- Duplicate-prevention logic.

\- Worker retry and acknowledgement behavior.

\- Dead Letter Queue handling.



\## 7.2 Multiple Worker Verification



Three worker replicas were verified running simultaneously.



RabbitMQ showed three active consumers on the main queue.



\## 7.3 Worker Recovery Verification



A controlled worker connection-disconnection test was performed.



The worker detected the connection error and successfully reconnected after the configured retry delay.



Docker process restart behavior was also verified.



\## 7.4 Duplicate Prevention Test



A controlled test was performed using the worker's database insertion function.



The same energy reading was inserted twice.



Results:



| Test | Inserted Records |

|---|---:|

| First insertion | 1 |

| Second insertion | 0 |



Only one unique record remained after the test.



\## 7.5 Batch Replay Test



A controlled five-record energy CSV batch was published to RabbitMQ twice.



Results:



| Processing | Records Read | Records Inserted |

|---|---:|---:|

| First processing | 5 | 5 |

| Replay processing | 5 | 0 |



This confirmed that replay processing did not create duplicate energy readings.



\## 7.6 Retry and DLQ Test



A controlled test used an intentionally missing raw data file.



The worker attempted processing three times.



The first two attempts followed the retry mechanism. The third attempt moved the message to the Dead Letter Queue.



The test verified the retry and DLQ workflow.



\## 7.7 Redis and WebSocket Test



A controlled Redis event was published on the channel:



`virelq:batch\_events`



The frontend successfully received the event through the FastAPI WebSocket endpoint.



This verified the complete live-event communication path.



\## 7.8 Current Database Snapshot



The following counts were verified in the running PostgreSQL database:



| Database Table | Current Records |

|---|---:|

| energy\_readings | 19 |

| solar\_readings | 14 |

| weather\_readings | 192 |

| solar\_reference | 8,760 |

| processed\_batches | 51 |



\### Batch Processing Status



| Status | Total Batches |

|---|---:|

| Completed | 48 |

| Failed | 3 |



The three failed batches were investigated. A successful PVGIS batch contains 8,760 solar reference records, while other successful weather batches contain 192 weather records.



The failed batch records were not manually deleted or modified.



\---



\# CHAPTER 8: RESULTS AND DISCUSSION



The implementation demonstrates that different energy-related data sources can be integrated into one data processing platform.



The distributed architecture separates data collection from processing.



RabbitMQ provides asynchronous batch communication, while independent workers process the incoming data.



PostgreSQL provides persistent storage, and database conflict handling supports duplicate prevention.



Redis Pub/Sub and FastAPI WebSockets provide live event delivery to the frontend.



Prometheus and Grafana provide monitoring information about the processing pipeline.



The system successfully demonstrates the main objectives of the approved project proposal.



\---



\# CHAPTER 9: LIMITATIONS AND FUTURE ENHANCEMENTS



\## 9.1 Current Limitations



\- Energy meter and inverter telemetry is simulated through CSV files.

\- Physical meter and inverter integration is not implemented.

\- Historical PVGIS data is reference data rather than live inverter output.

\- The prototype is designed for academic demonstration rather than direct utility control.

\- Current analytics depend on the available collected and stored datasets.



\## 9.2 Future Enhancements



Possible future improvements include:



1\. Integration with real smart meters.

2\. Direct solar inverter API integration.

3\. Advanced energy forecasting.

4\. Solar generation prediction using machine learning.

5\. Anomaly detection for unusual consumption.

6\. More detailed renewable energy analytics.

7\. Advanced alert notification mechanisms.

8\. Integration with additional industrial data sources.



These are future possibilities and are not claimed as completed features.



\---



\# CHAPTER 10: CONCLUSION



VIRELQ demonstrates the development of a distributed Energy Intelligence and Solar Monitoring Platform.



The system integrates external APIs and simulated telemetry through a Python-based ingestion pipeline.



RabbitMQ and multiple independent workers provide asynchronous data processing. PostgreSQL stores processed records, while FastAPI provides backend APIs.



Redis Pub/Sub and WebSockets support real-time event communication with the React dashboard.



Prometheus and Grafana provide system monitoring and observability.



The project demonstrates important data engineering concepts, including asynchronous processing, data validation, duplicate prevention, retry handling, dead-letter handling, persistent storage and real-time communication.



VIRELQ provides a reproducible, containerized and solar-focused prototype for energy intelligence and monitoring.



\---



\# REFERENCES



1\. FastAPI Documentation — https://fastapi.tiangolo.com/

2\. React Documentation — https://react.dev/

3\. TypeScript Documentation — https://www.typescriptlang.org/docs/

4\. PostgreSQL Documentation — https://www.postgresql.org/docs/

5\. RabbitMQ Documentation — https://www.rabbitmq.com/docs

6\. Redis Documentation — https://redis.io/docs/

7\. Prometheus Documentation — https://prometheus.io/docs/

8\. Grafana Documentation — https://grafana.com/docs/

9\. Docker Documentation — https://docs.docker.com/

10\. PVGIS — https://re.jrc.ec.europa.eu/pvg\_tools/en/

11\. Open-Meteo — https://open-meteo.com/



\---



\*\*PROJECT:\*\* VIRELQ  

\*\*TITLE:\*\* Energy Intelligence \& Solar Monitoring Platform  

\*\*PROJECT MODE:\*\* Individual Academic Project  

\*\*SUBMITTED BY:\*\* Areeba Sattar  

\*\*REGISTRATION NUMBER:\*\* 2025-AI-124



