"""
Tests for pyspark201907/pyspark072201.py

Covers the pure-logic helper functions extracted from the PySpark word-count
and average-computation demos.
"""
import pytest

from pyspark201907.pyspark072201 import (
    split_words,
    make_pair,
    sum_counts,
    swap_pair,
    compute_average,
    word_count,
    top_n,
)


# ---------------------------------------------------------------------------
# split_words
# ---------------------------------------------------------------------------

class TestSplitWords:
    def test_single_word(self):
        assert split_words("hello") == ["hello"]

    def test_multiple_words(self):
        assert split_words("life is short") == ["life", "is", "short"]

    def test_empty_string(self):
        assert split_words("") == [""]

    def test_extra_spaces(self):
        result = split_words("a  b")
        assert result == ["a", "", "b"]

    def test_leading_trailing_spaces(self):
        result = split_words(" hello ")
        assert result == ["", "hello", ""]


# ---------------------------------------------------------------------------
# make_pair
# ---------------------------------------------------------------------------

class TestMakePair:
    def test_normal_word(self):
        assert make_pair("python") == ("python", 1)

    def test_empty_word(self):
        assert make_pair("") == ("", 1)

    def test_numeric_string(self):
        assert make_pair("42") == ("42", 1)


# ---------------------------------------------------------------------------
# sum_counts
# ---------------------------------------------------------------------------

class TestSumCounts:
    def test_positive_ints(self):
        assert sum_counts(3, 5) == 8

    def test_with_zero(self):
        assert sum_counts(0, 7) == 7

    def test_negative(self):
        assert sum_counts(-1, 1) == 0

    def test_floats(self):
        assert sum_counts(1.5, 2.5) == 4.0


# ---------------------------------------------------------------------------
# swap_pair
# ---------------------------------------------------------------------------

class TestSwapPair:
    def test_string_int(self):
        assert swap_pair(("python", 5)) == (5, "python")

    def test_int_string(self):
        assert swap_pair((3, "abc")) == ("abc", 3)

    def test_same_type(self):
        assert swap_pair((1, 2)) == (2, 1)


# ---------------------------------------------------------------------------
# compute_average
# ---------------------------------------------------------------------------

class TestComputeAverage:
    def test_simple_list(self):
        assert compute_average([1, 2, 3, 4, 5]) == 3.0

    def test_single_element(self):
        assert compute_average([10]) == 10.0

    def test_empty_list(self):
        assert compute_average([]) == 0

    def test_floats(self):
        assert compute_average([1.5, 2.5]) == 2.0

    def test_negative_numbers(self):
        assert compute_average([-2, 2]) == 0.0

    def test_large_list(self):
        data = list(range(1, 101))
        assert compute_average(data) == 50.5


# ---------------------------------------------------------------------------
# word_count
# ---------------------------------------------------------------------------

class TestWordCount:
    def test_basic(self):
        lines = ["hello world", "hello"]
        result = word_count(lines)
        assert result == {"hello": 2, "world": 1}

    def test_empty_lines(self):
        assert word_count([]) == {}

    def test_single_line(self):
        result = word_count(["a b a"])
        assert result == {"a": 2, "b": 1}

    def test_sparkdata_sample(self):
        lines = [
            "life is short I use python",
            "I use python and php for life",
        ]
        result = word_count(lines)
        assert result["python"] == 2
        assert result["life"] == 2
        assert result["I"] == 2
        assert result["use"] == 2
        assert result["is"] == 1
        assert result["short"] == 1

    def test_repeated_word(self):
        lines = ["michael michael michael"]
        result = word_count(lines)
        assert result == {"michael": 3}


# ---------------------------------------------------------------------------
# top_n
# ---------------------------------------------------------------------------

class TestTopN:
    def test_basic(self):
        counts = {"a": 5, "b": 3, "c": 8}
        result = top_n(counts, 2)
        assert result == [("c", 8), ("a", 5)]

    def test_n_larger_than_dict(self):
        counts = {"x": 1}
        result = top_n(counts, 5)
        assert result == [("x", 1)]

    def test_n_zero(self):
        counts = {"a": 1, "b": 2}
        assert top_n(counts, 0) == []

    def test_empty_dict(self):
        assert top_n({}, 3) == []

    def test_all_same_count(self):
        counts = {"a": 1, "b": 1, "c": 1}
        result = top_n(counts, 2)
        assert len(result) == 2
        assert all(c == 1 for _, c in result)
