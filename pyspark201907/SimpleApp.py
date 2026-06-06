"""
SimpleApp.py
"""
import os

from pyspark.sql import SparkSession

HDFS_HOST = os.environ.get('HDFS_HOST', 'localhost')
HDFS_PORT = os.environ.get('HDFS_PORT', '9000')
logFile = f'hdfs://{HDFS_HOST}:{HDFS_PORT}/data/README.md'

spark = SparkSession.builder.appName('SimpleApp').getOrCreate()
logData = spark.read.text(logFile).cache()
numAs = logData.filter(logData.value.contains('a')).count()
numBs = logData.filter(logData.value.contains('b')).count()
print("Lines with a: %i, lines with b: %i" % (numAs, numBs))
spark.stop()
