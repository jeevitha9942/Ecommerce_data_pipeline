# E-Commerce Data Pipeline

## Project Overview
This project develops an automated E-Commerce Data Pipeline using Python, Apache Airflow, Apache Kafka, PostgreSQL, and Docker.

The pipeline extracts order data from a CSV file, transforms it by filtering completed orders and calculating the total amount, publishes the transformed orders to Kafka, and stores the processed data in PostgreSQL.

## Technologies Used
- Python
- Pandas
- Apache Airflow
- Apache Kafka
- PostgreSQL
- Docker and Docker Compose
- CSV

## Project Workflow

1. **Extract:** Read order details from `orders.csv`.
2. **Transform:** Filter orders with `Completed` status.
3. **Calculate:** Calculate total amount using quantity × price.
4. **Publish:** Send processed orders to the Kafka topic `ecommerce_orders`.
5. **Load:** Save processed data into a CSV file and PostgreSQL table.

## Project Structure

```text
Ecommerce_data_pipeline/
│
├── dags/
│   └── ecommerce_pipeline.py
│
├── data/
│   ├── orders.csv
│   └── processed_orders.csv
│
├── logs/
├── config/
├── plugins/
├── docker-compose.yaml
├── .env
└── README.md
```

## How to Run

1. Start Docker Desktop.
2. Open PowerShell in the project folder.
3. Start the services:

```bash
docker compose up -d
```

4. Open Airflow UI:

`http://localhost:8080`

5. Login using the configured Airflow credentials.
6. Find and trigger the DAG:

`ecommerce_data_pipeline`

7. Check the task status in Airflow Grid view.

## Sample Result

- Total source orders: 6
- Completed orders: 3
- Pending orders: 2
- Cancelled orders: 1
- Orders published to Kafka: 3
- Processed records loaded into PostgreSQL: 3

## Output Files

- `data/processed_orders.csv` – Contains transformed completed orders.
- PostgreSQL table: `ecommerce_orders`
- Kafka topic: `ecommerce_orders`

## Conclusion

This project demonstrates an end-to-end data engineering workflow, including data extraction, transformation, orchestration, streaming, and database loading.

## Project Demo

🎙️ Voice Explanation: [Watch / Listen to Project Explanation](https://drive.google.com/file/d/1x1SVbaepkIVmax3AuSPLPKgYmhnenvYu/view?usp=sharing)
