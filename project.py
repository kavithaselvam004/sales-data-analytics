# -------------------------------
# Step 1: Start Spark
# -------------------------------
from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Sales Big Data Project") \
    .getOrCreate()

# -------------------------------
# Step 2: Load Dataset
# -------------------------------
df = spark.read.csv("big_sales_data.csv", header=True, inferSchema=True)

df.show(5)

# -------------------------------
# Step 3: Monthly Sales Trend
# -------------------------------
from pyspark.sql.functions import month, year, sum

monthly_sales = df.groupBy(
    year("Order Date").alias("Year"),
    month("Order Date").alias("Month")
).agg(
    sum("Sales Amount").alias("Total Sales")
).orderBy("Year", "Month")

monthly_sales.show()

# -------------------------------
# Step 4: Top Products
# -------------------------------
top_products = df.groupBy("Product Name") \
    .agg(sum("Sales Amount").alias("Total Sales")) \
    .orderBy("Total Sales", ascending=False)

top_products.show()

# -------------------------------
# Step 5: Region-wise Analysis
# -------------------------------
region_sales = df.groupBy("Region") \
    .agg(sum("Sales Amount").alias("Total Sales"))

region_sales.show()

# -------------------------------
# Step 6: Save Results
# -------------------------------
monthly_sales.toPandas().to_csv("monthly_sales.csv", index=False)
top_products.toPandas().to_csv("top_products.csv", index=False)
region_sales.toPandas().to_csv("region_sales.csv", index=False)

print("Processing Completed ✅")