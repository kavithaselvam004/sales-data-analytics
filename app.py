import streamlit as st
from pyspark.sql import SparkSession
from pyspark.sql.functions import month, year, sum, to_date
import pandas as pd

# -------------------------------
# Page Config
# -------------------------------
st.set_page_config(page_title="Sales Dashboard", layout="wide")

# -------------------------------
# Title
# -------------------------------
st.title("📊 Sales Data Dashboard")
st.markdown("### Big Data Analytics using PySpark + Streamlit")

# -------------------------------
# Start Spark
# -------------------------------
spark = SparkSession.builder.appName("Sales App").getOrCreate()

# -------------------------------
# Load Data
# -------------------------------
df = spark.read.csv("big_sales_data.csv", header=True, inferSchema=True)
df = df.withColumn("Order Date", to_date(df["Order Date"]))

# -------------------------------
# Sidebar Filters
# -------------------------------
st.sidebar.header("🔍 Filters")

regions = df.select("Region").distinct().toPandas()["Region"].tolist()
selected_region = st.sidebar.selectbox("Select Region", regions)

categories = df.select("Category").distinct().toPandas()["Category"].tolist()
selected_category = st.sidebar.selectbox("Select Category", categories)

# Apply Filters
filtered_df = df.filter(
    (df["Region"] == selected_region) &
    (df["Category"] == selected_category)
)

# -------------------------------
# KPI Section
# -------------------------------
total_sales = filtered_df.groupBy().sum("Sales Amount").collect()[0][0]
total_qty = filtered_df.groupBy().sum("Quantity").collect()[0][0]
total_profit = filtered_df.groupBy().sum("Profit").collect()[0][0]

col1, col2, col3 = st.columns(3)

col1.metric("💰 Total Sales", f"{total_sales}")
col2.metric("📦 Total Quantity", f"{total_qty}")
col3.metric("📈 Total Profit", f"{round(total_profit,2)}")

st.markdown("---")

# -------------------------------
# Monthly Sales Trend
# -------------------------------
monthly_sales = filtered_df.groupBy(
    year("Order Date").alias("Year"),
    month("Order Date").alias("Month")
).agg(
    sum("Sales Amount").alias("Total Sales")
).orderBy("Year", "Month")

monthly_pd = monthly_sales.toPandas()

st.subheader("📈 Monthly Sales Trend")
st.line_chart(monthly_pd["Total Sales"])

# -------------------------------
# Top Products & Region Sales
# -------------------------------
col1, col2 = st.columns(2)

# Top Products
top_products = filtered_df.groupBy("Product Name") \
    .agg(sum("Sales Amount").alias("Total Sales")) \
    .orderBy("Total Sales", ascending=False)

top_pd = top_products.toPandas().head(10)

col1.subheader("🏆 Top Products")
col1.bar_chart(top_pd.set_index("Product Name"))

# Region-wise Sales
region_sales = df.groupBy("Region") \
    .agg(sum("Sales Amount").alias("Total Sales"))

region_pd = region_sales.toPandas()

col2.subheader("🌍 Region-wise Sales")
col2.bar_chart(region_pd.set_index("Region"))

# -------------------------------
# Raw Data (Optional)
# -------------------------------
with st.expander("📄 View Raw Data"):
    st.dataframe(filtered_df.toPandas())

# -------------------------------
# Footer
# -------------------------------
st.markdown("---")
st.markdown("✅ Developed using PySpark + Streamlit | Big Data Project")