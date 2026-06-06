"""
Tests for pyspark201907/sparkstreaming0730.py

Covers argument validation, tokenization helpers, and the pure-Python
streaming word-count logic.
"""
import pytest

from pyspark201907.sparkstreaming0730 import (
    validate_args,
    tokenize_line,
    make_word_pair,
    add_counts,
    streaming_word_count,
)


# ---------------------------------------------------------------------------
# validate_args
# ---------------------------------------------------------------------------

class TestValidateArgs:
    def test_valid_args(self):
        assert validate_args(["script.py", "/some/dir"]) is True

    def test_no_args(self):
        assert validate_args(["script.py"]) is False

    def test_too_many_args(self):
        assert validate_args(["script.py", "a", "b"]) is False

    def test_empty(self):
        assert validate_args([]) is False


# ---------------------------------------------------------------------------
# tokenize_line
# ---------------------------------------------------------------------------

class TestTokenizeLine:
    def test_basic(self):
        assert tokenize_line("hello world") == ["hello", "world"]

    def test_single_word(self):
        assert tokenize_line("hello") == ["hello"]

    def test_empty(self):
        assert tokenize_line("") == [""]

    def test_multiple_spaces(self):
        result = tokenize_line("a  b")
        assert result == ["a", "", "b"]


# ---------------------------------------------------------------------------
# make_word_pair
# ---------------------------------------------------------------------------

class TestMakeWordPair:
    def test_word(self):
        assert make_word_pair("spark") == ("spark", 1)

    def test_empty(self):
        assert make_word_pair("") == ("", 1)


# ---------------------------------------------------------------------------
# add_counts
# ---------------------------------------------------------------------------

class TestAddCounts:
    def test_basic(self):
        assert add_counts(2, 3) == 5

    def test_zero(self):
        assert add_counts(0, 0) == 0

    def test_negative(self):
        assert add_counts(-1, 5) == 4


# ---------------------------------------------------------------------------
# streaming_word_count
# ---------------------------------------------------------------------------

class TestStreamingWordCount:
    def test_basic(self):
        lines = ["hello world", "hello"]
        result = streaming_word_count(lines)
        assert result == {"hello": 2, "world": 1}

    def test_empty(self):
        assert streaming_word_count([]) == {}

    def test_single_word_line(self):
        assert streaming_word_count(["word"]) == {"word": 1}

    def test_multiple_lines(self):
        lines = [
            "life is short I use python",
            "I use python and php for life",
            "michael michael michael michael michael michael",
            "Kobe Kobe Kobe Kobe Kobe",
        ]
        result = streaming_word_count(lines)
        assert result["python"] == 2
        assert result["michael"] == 6
        assert result["Kobe"] == 5
        assert result["life"] == 2

    def test_ignores_empty_tokens(self):
        lines = ["a  b"]
        result = streaming_word_count(lines)
        assert result == {"a": 1, "b": 1}
