"""
SimpleApp.py
"""
import sys
import logging
from pyspark.sql import SparkSession

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)


def main():
    spark = None
    try:
        logFile = 'hdfs://myspark:9000/data/README.md'
        spark = SparkSession.builder.appName('SimpleApp').getOrCreate()
        logData = spark.read.text(logFile).cache()
        numAs = logData.filter(logData.value.contains('a')).count()
        numBs = logData.filter(logData.value.contains('b')).count()
        print("Lines with a: %i, lines with b: %i" % (numAs, numBs))
    except Exception as e:
        logger.error("SimpleApp failed: %s", e)
        sys.exit(1)
    finally:
        if spark is not None:
            spark.stop()


if __name__ == '__main__':
    main()
