import sys
import logging
from pyspark import SparkContext
from pyspark.streaming import StreamingContext

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)

if __name__ == '__main__':
    if len(sys.argv) != 2:
        print("Usage sparkstreaming0730.py <directory>", file=sys.stderr)
        sys.exit(-1)

    sc = None
    ssc = None
    try:
        sc = SparkContext(appName='streaming0730')
        ssc = StreamingContext(sc, 5)
        lines = ssc.socketTextStream('127.0.0.1', 9999)
        counts = lines.flatMap(lambda line: line.split(" ")).map(lambda word: (word, 1)).reduceByKey(lambda a, b: a + b)
        counts.pprint()
        ssc.start()
        ssc.awaitTermination()
    except KeyboardInterrupt:
        logger.info("Streaming stopped by user")
    except Exception as e:
        logger.error("Streaming application failed: %s", e)
        sys.exit(1)
    finally:
        if ssc is not None:
            ssc.stop(stopSparkContext=True, stopGraceFully=True)
        elif sc is not None:
            sc.stop()
