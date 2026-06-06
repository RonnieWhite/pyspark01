import sys


def validate_args(argv):
    """Validate command-line arguments.

    Args:
        argv: list of command-line arguments (like sys.argv)

    Returns:
        True if arguments are valid, False otherwise
    """
    return len(argv) == 2


def tokenize_line(line):
    """Split a line into individual words."""
    return line.split(" ")


def make_word_pair(word):
    """Create a (word, 1) pair for counting."""
    return (word, 1)


def add_counts(a, b):
    """Sum two counts."""
    return a + b


def streaming_word_count(lines):
    """Compute word counts from a list of text lines.

    Pure-Python implementation of the streaming word count logic.

    Args:
        lines: iterable of strings

    Returns:
        dict mapping word -> count
    """
    counts = {}
    for line in lines:
        for word in tokenize_line(line):
            if word:
                counts[word] = counts.get(word, 0) + 1
    return counts


if __name__ == '__main__':
    if not validate_args(sys.argv):
        print("Usage sparkstreaming0730.py <directory>", file=sys.stderr)
        sys.exit(-1)

    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext

    sc = SparkContext(appName='streaming0730')
    ssc = StreamingContext(sc, 5)
    lines = ssc.socketTextStream('127.0.0.1', 9999)
    counts = lines.flatMap(tokenize_line).map(make_word_pair).reduceByKey(add_counts)
    counts.pprint()
    ssc.start()
    ssc.awaitTermination()
