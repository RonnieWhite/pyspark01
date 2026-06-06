import os
import sys

from pyspark import SparkContext
from pyspark.streaming import StreamingContext

if __name__ == '__main__':
    if len(sys.argv) != 2:
        print("Usage sparkstreaming0730.py <directory>", file=sys.stderr)
        sys.exit(-1)

    STREAM_HOST = os.environ.get('SPARK_STREAM_HOST', '127.0.0.1')
    STREAM_PORT = int(os.environ.get('SPARK_STREAM_PORT', '9999'))

    sc = SparkContext(appName='streaming0730')
    ssc = StreamingContext(sc, 5)
    # lines = ssc.textFileStream(sys.argv[1])
    lines = ssc.socketTextStream(STREAM_HOST, STREAM_PORT)
    counts = lines.flatMap(lambda line: line.split(" ")).map(lambda word: (word, 1)).reduceByKey(lambda a, b: a + b)
    counts.pprint()
    ssc.start()
    ssc.awaitTermination()
