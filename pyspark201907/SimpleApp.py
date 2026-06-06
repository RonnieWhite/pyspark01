"""
SimpleApp.py
"""
from pyspark201907.shared import create_spark_session, count_lines_containing

LOG_FILE = 'hdfs://myspark:9000/data/README.md'

spark = create_spark_session('SimpleApp')
logData = spark.read.text(LOG_FILE).cache()

counts = count_lines_containing(logData, 'a', 'b')
print("Lines with a: %i, lines with b: %i" % (counts['a'], counts['b']))

spark.stop()
