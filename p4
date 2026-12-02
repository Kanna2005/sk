# Prerequisite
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
from pyspark import SparkContext

# Create SparkContext
sc = SparkContext.getOrCreate()

# Sample text lines
data = [
    "Apache Spark is fast",
    "Spark is used for big data",
    "Big data processing with Spark"
]

# Create an RDD from the text
textRDD = sc.parallelize(data)

# Split each line into individual words
wordsRDD = textRDD.flatMap(lambda line: line.split())

# Convert each word into a (word, 1) pair
wordPairsRDD = wordsRDD.map(lambda word: (word.lower(), 1))

# Count occurrences of each word
wordCountsRDD = wordPairsRDD.reduceByKey(lambda a, b: a + b)

# Display the result alphabetically
for word, count in sorted(wordCountsRDD.collect()):
    print(f"{word}: {count}")
