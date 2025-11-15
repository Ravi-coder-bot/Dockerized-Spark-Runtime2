import os
import json
import sys
import base64
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType


def run_job(inputs, output_path, job_id):
    """
    This function is called by the orchestrator OR directly via CLI.
    """
    spark = SparkSession.builder \
        .appName(f"TopCustomersRevenue-{job_id}") \
        .master("local[*]") \
        .getOrCreate()

    try:
        customers_df = spark.read.csv(inputs["customers"], header=True, inferSchema=True)
        orders_df = spark.read.csv(inputs["orders"], header=True, inferSchema=True)
        order_items_df = spark.read.csv(inputs["order_items"], header=True, inferSchema=True)
        products_df = spark.read.csv(inputs["products"], header=True, inferSchema=True)

    except Exception as e:
        print(f"Error reading input files: {e}", file=sys.stderr)
        spark.stop()
        return 1

    # Calculate revenue
    order_items_df = order_items_df.withColumn(
        "revenue",
        F.col("quantity") * F.col("unit_price").cast(DoubleType())
    )

    joined = (
        orders_df.join(order_items_df, "order_id")
                 .join(customers_df, "customer_id")
    )

    # Top customers
    top_customers_df = joined.groupBy("customer_id", "name") \
        .agg(F.sum("revenue").alias("total_revenue")) \
        .orderBy(F.col("total_revenue").desc()) \
        .limit(10)

    top_customers = [
        json.loads(row) for row in top_customers_df.toJSON().collect()
    ]

    # Monthly revenue
    monthly_rev_df = joined.withColumn(
        "month", F.date_format(F.col("order_date"), "yyyy-MM")
    ).groupBy("month").agg(F.sum("revenue").alias("monthly_revenue")) \
     .orderBy("month")

    monthly_revenue = [
        json.loads(row) for row in monthly_rev_df.toJSON().collect()
    ]

    result = {
        "job_id": job_id,
        "top_customers": top_customers,
        "monthly_revenue": monthly_revenue
    }

    os.makedirs(output_path, exist_ok=True)
    output_file = os.path.join(output_path, f"{job_id}_result.json")

    with open(output_file, "w") as f:
        json.dump(result, f, indent=4)

    spark.stop()
    return output_file


# -------------------------------------------------------------------
# CLI ENTRYPOINT (CRITICAL)
# -------------------------------------------------------------------
if __name__ == "__main__":
    if len(sys.argv) != 4:
        print("Usage: python top_customers_revenue.py <job_id> <inputs_base64> <output_path>")
        sys.exit(1)

    job_id = sys.argv[1]
    base64_inputs = sys.argv[2]
    output_path = sys.argv[3]

    try:
        decoded = base64.b64decode(base64_inputs).decode("utf-8")
        inputs = json.loads(decoded)
    except Exception as e:
        print(f"Error decoding inputs: {e}", file=sys.stderr)
        sys.exit(1)

    result = run_job(inputs, output_path, job_id)

    if result == 1:
        sys.exit(1)
    else:
        print(f"Job output written to: {result}")
        sys.exit(0)
