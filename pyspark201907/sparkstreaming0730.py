import sys

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

from pyspark201907.shared.text_processing import word_count

if __name__ == '__main__':
    if len(sys.argv) != 2:
        print("Usage sparkstreaming0730.py <directory>", file=sys.stderr)
        sys.exit(-1)

    sc = SparkContext(appName='streaming0730')
    ssc = StreamingContext(sc, 5)
    lines = ssc.socketTextStream('127.0.0.1', 9999)
    counts = lines.transform(lambda rdd: word_count(rdd))
    counts.pprint()
    ssc.start()
    ssc.awaitTermination()
