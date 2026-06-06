"""
Tests for pyspark201907/SimpleApp.py

Covers the line-counting and formatting helpers extracted from the
SimpleApp Spark job.
"""
import pytest

from pyspark201907.SimpleApp import count_lines_containing, format_counts


# ---------------------------------------------------------------------------
# count_lines_containing
# ---------------------------------------------------------------------------

class TestCountLinesContaining:
    def test_basic_a(self):
        lines = ["apple", "banana", "cherry"]
        assert count_lines_containing(lines, "a") == 2

    def test_basic_b(self):
        lines = ["apple", "banana", "cherry"]
        assert count_lines_containing(lines, "b") == 1

    def test_no_match(self):
        lines = ["hello", "world"]
        assert count_lines_containing(lines, "z") == 0

    def test_empty_lines(self):
        assert count_lines_containing([], "a") == 0

    def test_case_sensitive(self):
        lines = ["Apple", "apple"]
        assert count_lines_containing(lines, "A") == 1

    def test_multichar_search(self):
        lines = ["pyspark is great", "spark streaming", "no match"]
        assert count_lines_containing(lines, "spark") == 2

    def test_empty_string_char(self):
        lines = ["abc", "def"]
        assert count_lines_containing(lines, "") == 2

    def test_special_characters(self):
        lines = ["hello!", "world?", "foo"]
        assert count_lines_containing(lines, "!") == 1

    def test_single_line_match(self):
        lines = ["a"]
        assert count_lines_containing(lines, "a") == 1

    def test_single_line_no_match(self):
        lines = ["b"]
        assert count_lines_containing(lines, "a") == 0


# ---------------------------------------------------------------------------
# format_counts
# ---------------------------------------------------------------------------

class TestFormatCounts:
    def test_basic(self):
        result = format_counts(10, 20)
        assert result == "Lines with a: 10, lines with b: 20"

    def test_zeros(self):
        assert format_counts(0, 0) == "Lines with a: 0, lines with b: 0"

    def test_large_numbers(self):
        result = format_counts(1000000, 999999)
        assert result == "Lines with a: 1000000, lines with b: 999999"
