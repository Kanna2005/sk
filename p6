# %pip install pyspark==4.2.0.

#Prerequisite
!java -version
import sys
import pyspark
print("Python version:", sys.version)
print("PySpark version:", pyspark.__version__)
from pyspark.sql import SparkSession
from pyspark import SparkContext
spark = SparkSession.builder \
.appName("SparkPracticals") \
.getOrCreate()
sc = spark.sparkContext
print("Spark version:", spark.version)
print("Scala version:",
spark._jvm.scala.util.Properties.versionNumberString())

Code:
from pyspark.sql import SparkSession
from pyspark.sql.functions import sum as _sum, col

# Create SparkSession
spark = SparkSession.builder \
    .appName("TotalSpentByCustomer") \
    .getOrCreate()

# Sample transaction data: customer ID and amount spent
data = [
    (1, 100.0),
    (2, 200.0),
    (1, 50.0),
    (3, 75.0),
    (2, 125.0),
    (3, 25.0),
    (1, 200.0),
    (4, 300.0),
    (2, 50.0)
]

columns = ["customerID", "amount"]

# Create DataFrame
transactions = spark.createDataFrame(data, columns)

print("Transaction Data:")
transactions.show()

# Calculate total amount spent by each customer
totalSpent = transactions.groupBy("customerID").agg(
    _sum("amount").alias("totalSpent")
)

# Sort by total spent in descending order
totalSpent = totalSpent.orderBy(col("totalSpent").desc())

print("Total Spent by Each Customer:")
totalSpent.show()
