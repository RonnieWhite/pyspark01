"""
@author     ：bai.chenghui
@date       ：Created in 2019/7/22 13:07
@description：
@modified By：
@version:     
"""


def split_words(line):
    """Split a line into words."""
    return line.split(' ')


def make_pair(word):
    """Map a word to a (word, 1) pair."""
    return (word, 1)


def sum_counts(a, b):
    """Reduce function to sum counts."""
    return a + b


def swap_pair(pair):
    """Swap key and value in a pair."""
    return (pair[1], pair[0])


def compute_average(data):
    """Compute the average of a list of numbers."""
    if not data:
        return 0
    return sum(data) / len(data)


def word_count(lines):
    """Compute word counts from a list of lines.

    Returns a dict mapping word -> count.
    """
    counts = {}
    for line in lines:
        for word in split_words(line):
            if word:
                counts[word] = counts.get(word, 0) + 1
    return counts


def top_n(counts, n):
    """Return the top N words by count.

    Args:
        counts: dict mapping word -> count
        n: number of top entries to return

    Returns:
        list of (word, count) tuples sorted by count descending
    """
    sorted_items = sorted(counts.items(), key=lambda x: x[1], reverse=True)
    return sorted_items[:n]


def demo1(sc, data_path):
    distdata = sc.textFile(data_path)
    map_rdd = (distdata
               .flatMap(split_words)
               .map(make_pair)
               .reduceByKey(sum_counts)
               .map(swap_pair)
               .sortByKey(False)
               .map(swap_pair))
    print(map_rdd.take(2))
    sc.stop()


def demo2(sc):
    data = [1, 2, 3, 4, 5]
    dist_data = sc.parallelize(data)
    sums = dist_data.reduce(sum_counts)
    avgs = sums / len(data)
    print(avgs)


def main():
    from pyspark import SparkConf, SparkContext
    conf = SparkConf().setMaster('local[2]').setAppName('pyspark072201')
    sc = SparkContext(conf=conf)
    data_path = "file:///E:/IdeaProjects/pyspark01/pyspark201907/data/sparkdata"
    # demo1(sc, data_path)
    demo2(sc)


if __name__ == '__main__':
    main()
