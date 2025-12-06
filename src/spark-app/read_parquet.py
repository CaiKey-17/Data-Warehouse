from pyspark.sql import SparkSession

# Tạo SparkSession
spark = SparkSession.builder \
    .appName("ReadParquet") \
    .getOrCreate()

# Đọc file Parquet
df = spark.read.parquet("parquet_data/customers")

# Hiển thị 10 dòng đầu tiên
df.show(10, truncate=False)

# Hiển thị schema
df.printSchema()
