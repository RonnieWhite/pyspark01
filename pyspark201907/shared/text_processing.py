"""
Reusable text-processing pipelines for Spark RDDs and DataFrames.

The ``word_count`` and ``count_lines_containing`` helpers replace the
identical lambda chains that were duplicated across multiple scripts.
"""


def word_count(rdd, delimiter=" "):
    """Return an RDD of ``(word, count)`` pairs sorted by count descending.

    Pipeline: flatMap(split) → map(word, 1) → reduceByKey(+) → sortByKey(desc)

    Parameters
    ----------
    rdd : pyspark.RDD
        An RDD whose elements are strings (lines of text).
    delimiter : str
        Token separator (default ``" "``).
    """
    return (
        rdd.flatMap(lambda line: line.split(delimiter))
        .map(lambda word: (word, 1))
        .reduceByKey(lambda a, b: a + b)
        .map(lambda pair: (pair[1], pair[0]))
        .sortByKey(False)
        .map(lambda pair: (pair[1], pair[0]))
    )


def count_lines_containing(df, *keywords):
    """Return a dict mapping each keyword to its line count in *df*.

    Parameters
    ----------
    df : pyspark.sql.DataFrame
        A DataFrame with a ``value`` column (e.g. from ``spark.read.text``).
    keywords : str
        One or more substrings to search for.
    """
    return {kw: df.filter(df.value.contains(kw)).count() for kw in keywords}
