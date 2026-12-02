install: 
%pip install pyspark==4.2.0

Prerequisite:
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
from operator import add

# Create SparkContext
sc = SparkContext.getOrCreate()

# Sample records: (userID, movieID, rating)
# This small sample demonstrates the algorithm;
# it is not the full one-million-rating dataset.

sampleRatings = [
    (1, 1, 5.0), (1, 2, 4.0), (1, 3, 4.0), (1, 4, 3.0),
    (2, 1, 4.0), (2, 2, 5.0), (2, 3, 3.0),
    (3, 1, 4.0), (3, 2, 4.0), (3, 5, 5.0),
    (4, 1, 3.0), (4, 3, 5.0), (4, 4, 4.0),
    (5, 2, 4.0), (5, 3, 4.0), (5, 5, 4.0),
    (6, 1, 5.0), (6, 2, 3.0), (6, 4, 4.0)
]

# Movie ID to movie name lookup table
movieNames = {
    1: "Toy Story (1995)",
    2: "Jumanji (1995)",
    3: "Grumpier Old Men (1995)",
    4: "Waiting to Exhale (1995)",
    5: "Father of the Bride Part II (1995)"
}

# Define target movie
TARGET_MOVIE_ID = 1

# Create RDD from sample ratings
ratingsRDD = sc.parallelize(sampleRatings)

# Pair each user with the movie IDs they rated
userMoviePairs = ratingsRDD.map(lambda r: (r[0], r[1]))

# Find users who rated the target movie
targetUsers = userMoviePairs.filter(
    lambda pair: pair[1] == TARGET_MOVIE_ID
).map(lambda pair: (pair[0], 1))

# Group movie IDs by user
moviesByUser = userMoviePairs.groupByKey().mapValues(list)

# Find users who rated the target movie
targetRaters = moviesByUser.filter(
    lambda pair: TARGET_MOVIE_ID in pair[1]
)

# Find other movies rated by those users
coRatedMovies = targetRaters.flatMap(
    lambda pair: [
        (movieID, 1)
        for movieID in pair[1]
        if movieID != TARGET_MOVIE_ID
    ]
)

# Count how many users rated both movies
similarCounts = coRatedMovies.reduceByKey(add)

# Broadcast movie names
movieNamesBroadcast = sc.broadcast(movieNames)

# Add movie names and sort results
results = similarCounts.map(
    lambda pair: (
        pair[0],
        pair[1],
        movieNamesBroadcast.value.get(pair[0], "Unknown Movie")
    )
).sortBy(lambda x: (-x[1], x[0])).collect()

# Display results
print("Movies similar to:", movieNames[TARGET_MOVIE_ID])

print("Ranked by number of users who also rated the target movie:")

for movieID, count, title in results:
    print("{} (ID: {}) - co-ratings: {}".format(
        title, movieID, count
    ))
