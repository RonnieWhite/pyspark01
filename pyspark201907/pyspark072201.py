"""
@author     ：bai.chenghui
@date       ：Created in 2019/7/22 13:07
@description：
@modified By：
@version:     
"""
from pyspark201907.shared import create_spark_context, word_count

DATA_PATH = "file:///E:/IdeaProjects/pyspark01/pyspark201907/data/sparkdata"

sc = create_spark_context('pyspark072201')
distdata = sc.textFile(DATA_PATH)


def demo1():
    wc_rdd = word_count(distdata)
    # topN
    print(wc_rdd.take(2))
    sc.stop()


def demo2():
    # 求均值
    data = [1, 2, 3, 4, 5]
    dist_data = sc.parallelize(data)
    sums = dist_data.reduce(lambda x, y: x + y)
    avgs = sums / len(data)
    print(avgs)


def main():
    # demo1()
    demo2()


if __name__ == '__main__':
    main()
