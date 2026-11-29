from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("test").getOrCreate()
print("Version Spark :", spark.version)
spark.range(5).show()
spark.stop()