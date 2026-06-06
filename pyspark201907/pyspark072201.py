"""
@author     ：bai.chenghui
@date       ：Created in 2019/7/22 13:07
@description：
@modified By：
@version:
"""
import sys
import logging
from pyspark import SparkConf, SparkContext

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)


def demo1(sc):
    try:
        distdata = sc.textFile("file:///E:/IdeaProjects/pyspark01/pyspark201907/data/sparkdata")
        map_rdd = distdata.flatMap(lambda line: line.split(' ')) \
            .map(lambda x: (x, 1)).reduceByKey(lambda x, y: x + y) \
            .map(lambda x: (x[1], x[0])).sortByKey(False).map(lambda x: (x[1], x[0]))
        # topN
        print(map_rdd.take(2))
    except Exception as e:
        logger.error("demo1 failed: %s", e)
        raise


def demo2(sc):
    data = [1, 2, 3, 4, 5]
    if not data:
        logger.warning("demo2: input data is empty, cannot compute average")
        return
    try:
        dist_data = sc.parallelize(data)
        sums = dist_data.reduce(lambda x, y: x + y)
        avgs = sums / len(data)
        print(avgs)
    except Exception as e:
        logger.error("demo2 failed: %s", e)
        raise


def main():
    sc = None
    try:
        conf = SparkConf().setMaster('local[2]').setAppName('pyspark072201')
        sc = SparkContext(conf=conf)
        # demo1(sc)
        demo2(sc)
    except Exception as e:
        logger.error("Application failed: %s", e)
        sys.exit(1)
    finally:
        if sc is not None:
            sc.stop()


if __name__ == '__main__':
    main()
