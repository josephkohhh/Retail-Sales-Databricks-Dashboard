# Databricks notebook source
# DBTITLE 1,Business Requirement
# MAGIC %md
# MAGIC # Retail Sales Project
# MAGIC ### #1.total no. of customers 
# MAGIC ### #2. total no. of orders based on time period
# MAGIC ### #3. total no. of sales based on time period
# MAGIC ### #4. total profit
# MAGIC ### #5. top sales by state
# MAGIC ### #6. most profitable by country and region
# MAGIC ### #7. top sales category products
# MAGIC ### #8. top 10 sales sub category products
# MAGIC ### #9. most ordered quantity product
# MAGIC ### #10. top customer based on sales, city 
# MAGIC
# MAGIC ### #Note: dashboard/notebook shd be refresh based on weekly, monthly, yearly basis

# COMMAND ----------

# DBTITLE 1,Dropdown
dbutils.widgets.dropdown('time_period', 'Weekly', ['Weekly','Monthly','Yearly'])

# COMMAND ----------

# DBTITLE 1,Imports
from datetime import date, timedelta
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# COMMAND ----------

# DBTITLE 1,datetime formula - weekly/monthly
# Get widget input
time_period = dbutils.widgets.get('time_period')
today = date.today()

print(f"Today: {today}")
print(f"Time period: {time_period}")

if time_period == 'Weekly':
    # Previous week Monday
    start_date = today - timedelta(days=today.weekday() + 7)
    # Previous week Sunday
    end_date = start_date + timedelta(days=6)

elif time_period == 'Monthly':
    # First day of this month
    first_day_this_month = today.replace(day=1)
    # Last day of previous month
    end_date = first_day_this_month - timedelta(days=1)
    # First day of previous month
    start_date = end_date.replace(day=1)

elif time_period == 'Yearly':
    # Previous year
    start_date = date(today.year - 1, 1, 1)
    end_date = date(today.year - 1, 12, 31)

else:
    raise ValueError("Invalid time_period. Must be 'Weekly' or 'Monthly'.")

print(f"Start date: {start_date}")
print(f"End date: {end_date}")


# COMMAND ----------

# DBTITLE 1,Create a dateframe
df_source = spark.table('workspace.default.superstore')
#df_source.display()

df_source.createOrReplaceTempView('sample')


# COMMAND ----------

# DBTITLE 1,Table schema
df_source.printSchema()

# COMMAND ----------

# DBTITLE 1,sample data
#df_source.limit(3).display()

# COMMAND ----------

# DBTITLE 1,Remove duplicate records
# remove dup records
df = df_source.distinct()

# COMMAND ----------

# DBTITLE 1,Date filtered records
df_date_filtered = df.filter(df.Order_Date.between(start_date, end_date))

# COMMAND ----------

# DBTITLE 1,#1. total no. of customers
total_no_of_customers = df.count()
#print(f"Total no. of customers: {total_no_of_customers}")

df_total_customer = spark.createDataFrame([(total_no_of_customers,)], ["total_customers"])
df_total_customer.display()

# COMMAND ----------

# DBTITLE 1,#2. total no. of orders based on time period
# Count distinct orders in the date range
#df.filter(df.Order_Date.between(start_date, end_date)).select(df.Order_id).distinct().display()
count = df_date_filtered.select(df_date_filtered.Order_id).distinct().count()
#print(f'Total no. of orders between {start_date} - {end_date}: {count}')
df_total_orders = spark.createDataFrame([(count,)], ["total_orders"])
df_total_orders.display()

#spark.sql(f"""
    #SELECT COUNT(DISTINCT Order_id) AS total_orders
    #FROM sample
    #WHERE Order_Date BETWEEN '{start_date}' AND '{end_date}'
#""").display()

# COMMAND ----------

# DBTITLE 1,#3. total no. of sales based on time period
# Total sales in the date range
#df.filter(df.Order_Date.between(start_date, end_date)).display()
total_sales_df = df_date_filtered.agg(F.sum(df_date_filtered.Sales))
total_sales_df = round(total_sales_df.collect()[0][0],2)
print(f'Total sales between {start_date} - {end_date}: ${total_sales_df:.2f}')

#spark.sql(f"""
   # SELECT SUM(Sales) AS total_sales
   # FROM sample
   # WHERE Order_Date BETWEEN '{start_date}' AND '{end_date}'
#""").display()


# COMMAND ----------

# DBTITLE 1,#4. total profit based on time period
# Total sales in the date range
#df.filter(df.Order_Date.between(start_date, end_date)).display()
total_sales_df = df_date_filtered.agg(F.sum(df_date_filtered.Profit))
total_sales_df = round(total_sales_df.collect()[0][0],2)
print(f'Total profit between {start_date} - {end_date}: ${total_sales_df:.2f}')

# COMMAND ----------

# DBTITLE 1,#5. Top sales by State
# Top sales by state in the date range
df_top_sales = df_date_filtered.groupBy(df_date_filtered.State).\
                agg(F.max(df_date_filtered.Sales).\
                alias('top_sales'))
df_top_sales.display()

# COMMAND ----------

# DBTITLE 1,#6. Most profitable by country and region
# Most profitable by country and region in the date range
df_most_profitable = df_date_filtered.groupBy(df_date_filtered.Country,df.Region).\
                     agg(F.max(df_date_filtered.Profit).\
                     alias('most_profitable'))

df_most_profitable.display()

# COMMAND ----------

# DBTITLE 1,#7. Top Sales by Category product
# Top sales by category in the date range
window = Window.partitionBy(df_date_filtered.Category).orderBy(F.desc(df_date_filtered.Sales))

df_top_sales = df_date_filtered.withColumn("rank", F.dense_rank().\
               over(window)).\
               filter("rank == 1")

df_top_sales.select(df_top_sales.Category,df_top_sales.Product_Name,df_top_sales.Sales).display()


# COMMAND ----------

# DBTITLE 1,#8. Top 10 sales sub category product
window = Window.partitionBy(df_date_filtered.Sub_Category).orderBy(F.desc(df_date_filtered.Sales))

df_top10_sales = df_date_filtered.withColumn("rank", F.dense_rank().\
                 over(window)).\
                 filter('rank <=10').\
                 select(df_date_filtered.Sub_Category,df_date_filtered.Product_Name,df_date_filtered.Sales,'rank')
df_top10_sales.display()

# COMMAND ----------

# DBTITLE 1,#9. most ordered quantity product
# Total quantity per product
df_total_qty = df_date_filtered.groupBy('Product_Name').agg(F.sum(df_date_filtered.Quantity).alias('total_qty'))
# Max quantity per product
max_qty = df_total_qty.agg(F.max(df_total_qty.total_qty).\
          alias('max_qty')).collect()[0]["max_qty"]

# Filter all products with max quantity
df_most_ordered = df_total_qty.filter(df_total_qty.total_qty == max_qty)
df_most_ordered.display()


# COMMAND ----------

# DBTITLE 1,#10. top customer based on sales, city
df_customer_sales = df_date_filtered.groupBy(df_date_filtered.City,df_date_filtered.Customer_id).\
                    agg(F.sum(df_date_filtered.Sales).alias('total_sales'))

window = Window.partitionBy('City').orderBy(F.desc('total_sales'))

df_ranked = df_customer_sales.withColumn('rank',F.dense_rank().over(window))

df_top_customers = df_ranked.filter(df_ranked.rank == 1).drop('rank')

df_top_customers.display()

# COMMAND ----------


