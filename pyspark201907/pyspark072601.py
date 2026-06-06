"""
@author     ：bai.chenghui
@date       ：Created in 2019/7/26 17:00
@description：
@modified By：
@version:
"""
import sys
import logging
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)


def main():
    spark = None
    try:
        spark = SparkSession.builder.appName("Python Spark SQL basic example")\
            .config("spark.some.config.option", "some-value").getOrCreate()
        df = spark.read.json('file:///E:/IdeaProjects/pyspark01/pyspark201907/data/people.json')
        df.createOrReplaceTempView('person')
        sqlDF = spark.sql("SELECT * FROM person")
        sqlDF.show()
    except Exception as e:
        logger.error("Spark SQL application failed: %s", e)
        sys.exit(1)
    finally:
        if spark is not None:
            spark.stop()


if __name__ == '__main__':
    main()
