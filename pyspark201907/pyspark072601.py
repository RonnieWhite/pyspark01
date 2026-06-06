"""
@author     ：bai.chenghui
@date       ：Created in 2019/7/26 17:00
@description：
@modified By：
@version:     
"""
from pyspark201907.shared import create_spark_session

DATA_PATH = 'file:///E:/IdeaProjects/pyspark01/pyspark201907/data/people.json'

spark = create_spark_session(
    "Python Spark SQL basic example",
    config={"spark.some.config.option": "some-value"},
)
df = spark.read.json(DATA_PATH)
df.createOrReplaceTempView('person')
sqlDF = spark.sql("SELECT * FROM person")
sqlDF.show()
