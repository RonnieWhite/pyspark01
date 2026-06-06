"""
SimpleApp.py
"""


def count_lines_containing(lines, char):
    """Count lines that contain the given character.

    Args:
        lines: iterable of strings
        char: character to search for

    Returns:
        number of lines containing char
    """
    return sum(1 for line in lines if char in line)


def format_counts(num_as, num_bs):
    """Format the count results as a human-readable string."""
    return "Lines with a: %i, lines with b: %i" % (num_as, num_bs)


def main():
    from pyspark.sql import SparkSession
    log_file = 'hdfs://myspark:9000/data/README.md'
    spark = SparkSession.builder.appName('SimpleApp').getOrCreate()
    log_data = spark.read.text(log_file).cache()
    num_as = log_data.filter(log_data.value.contains('a')).count()
    num_bs = log_data.filter(log_data.value.contains('b')).count()
    print(format_counts(num_as, num_bs))
    spark.stop()


if __name__ == '__main__':
    main()
