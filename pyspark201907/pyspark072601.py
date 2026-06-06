"""
@author     ：bai.chenghui
@date       ：Created in 2019/7/26 17:00
@description：
@modified By：
@version:     
"""
import os

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Python Spark SQL basic example") \
    .config("spark.some.config.option", "some-value").getOrCreate()

DATA_DIR = os.environ.get('SPARK_DATA_DIR', os.path.join(os.path.dirname(__file__), 'data'))
df = spark.read.json(os.path.join(DATA_DIR, 'people.json'))
df.createOrReplaceTempView('person')
sqlDF = spark.sql("SELECT * FROM person")
sqlDF.show()
