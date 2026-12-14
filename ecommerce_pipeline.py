
from airflow.sdk import dag, task
from datetime import datetime
import pandas as pd


@dag(
    dag_id="ecommerce_data_pipeline",
    start_date=datetime(2026, 12, 14),
    schedule=None,
    catchup=False
)
def ecommerce_pipeline():

    # STEP 1: Start Pipeline
    @task
    def start_pipeline():
        print("E-Commerce Data Pipeline Started!")

    # STEP 2: Extract Data
    @task
    def extract_data():

        file_path = "/opt/airflow/data/orders.csv"

        df = pd.read_csv(file_path)

        print("EXTRACTED ORDER DATA:")
        print(df.to_string())

        print("Total Orders:", len(df))

        return df.to_dict(orient="records")

    # STEP 3: Transform Data
    @task
    def transform_data(records):

        df = pd.DataFrame(records)

        # Filter completed orders
        df = df[df["status"] == "Completed"].copy()

        # Calculate total amount
        df["total_amount"] = (
            df["quantity"] * df["price"]
        )

        print("TRANSFORMED ORDER DATA:")
        print(df.to_string())

        print("Completed Orders:", len(df))

        return df.to_dict(orient="records")

    # STEP 4: Publish Orders to Kafka
    @task
    def publish_to_kafka(records):

        from kafka import KafkaProducer
        import json

        producer = KafkaProducer(
            bootstrap_servers="172.31.103.195:9092",
            value_serializer=lambda x: json.dumps(
                x, default=str
            ).encode("utf-8")
        )

        try:
            for record in records:

                future = producer.send(
                    "ecommerce_orders",
                    record
                )

                future.get(timeout=10)

                print("KAFKA ORDER SENT:", record)

            producer.flush()

            print("ALL ORDERS SENT TO KAFKA!")

        finally:
            producer.close()

        return len(records)

    # STEP 5: Load Data into CSV and PostgreSQL
    @task
    def load_data(records):

        import psycopg2

        df = pd.DataFrame(records)

        # Save processed CSV
        output_path = "/opt/airflow/data/processed_orders.csv"

        df.to_csv(output_path, index=False)

        print("CSV LOADED SUCCESSFULLY!")

        # Connect to PostgreSQL
        conn = psycopg2.connect(
            host="postgres",
            database="airflow",
            user="airflow",
            password="airflow",
            port="5432"
        )

        cursor = conn.cursor()

        try:
            for _, row in df.iterrows():

                cursor.execute("""
                    INSERT INTO ecommerce_orders
                    (
                        order_id,
                        customer_name,
                        product,
                        quantity,
                        price,
                        status,
                        total_amount
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s)

                    ON CONFLICT (order_id)
                    DO UPDATE SET
                        customer_name = EXCLUDED.customer_name,
                        product = EXCLUDED.product,
                        quantity = EXCLUDED.quantity,
                        price = EXCLUDED.price,
                        status = EXCLUDED.status,
                        total_amount = EXCLUDED.total_amount
                """, (
                    int(row["order_id"]),
                    row["customer_name"],
                    row["product"],
                    int(row["quantity"]),
                    float(row["price"]),
                    row["status"],
                    float(row["total_amount"])
                ))

            conn.commit()

            print("POSTGRESQL LOADED SUCCESSFULLY!")
            print("Total Records Loaded:", len(df))

        except Exception:
            conn.rollback()
            raise

        finally:
            cursor.close()
            conn.close()

    # STEP 6: Pipeline Execution
    start = start_pipeline()

    extracted = extract_data()

    transformed = transform_data(extracted)

    kafka_published = publish_to_kafka(transformed)

    loaded = load_data(transformed)

    start >> extracted >> transformed

    transformed >> kafka_published >> loaded


ecommerce_pipeline()
