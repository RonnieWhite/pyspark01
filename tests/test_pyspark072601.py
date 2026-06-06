"""
Tests for pyspark201907/pyspark072601.py

Covers JSON parsing, SQL query building, and person-filtering helpers
extracted from the Spark SQL demo.
"""
import pytest

from pyspark201907.pyspark072601 import (
    parse_person_record,
    build_select_query,
    filter_persons,
)


# ---------------------------------------------------------------------------
# parse_person_record
# ---------------------------------------------------------------------------

class TestParsePersonRecord:
    def test_valid_json(self):
        result = parse_person_record('{"firstName": "Bill", "lastName": "Gates"}')
        assert result == {"firstName": "Bill", "lastName": "Gates"}

    def test_missing_field(self):
        result = parse_person_record('{"firstName": "Bill"}')
        assert result == {"firstName": "Bill", "lastName": ""}

    def test_empty_json_object(self):
        result = parse_person_record('{}')
        assert result == {"firstName": "", "lastName": ""}

    def test_invalid_json(self):
        assert parse_person_record("not json") is None

    def test_none_input(self):
        assert parse_person_record(None) is None

    def test_empty_string(self):
        assert parse_person_record("") is None

    def test_extra_fields_ignored(self):
        result = parse_person_record(
            '{"firstName": "Ada", "lastName": "Lovelace", "age": 36}'
        )
        assert result == {"firstName": "Ada", "lastName": "Lovelace"}


# ---------------------------------------------------------------------------
# build_select_query
# ---------------------------------------------------------------------------

class TestBuildSelectQuery:
    def test_select_all(self):
        assert build_select_query("person") == "SELECT * FROM person"

    def test_select_columns(self):
        result = build_select_query("person", ["firstName", "lastName"])
        assert result == "SELECT firstName, lastName FROM person"

    def test_single_column(self):
        result = build_select_query("users", ["id"])
        assert result == "SELECT id FROM users"

    def test_empty_columns_uses_star(self):
        assert build_select_query("t", []) == "SELECT * FROM t"


# ---------------------------------------------------------------------------
# filter_persons
# ---------------------------------------------------------------------------

class TestFilterPersons:
    def test_filter_by_first_name(self):
        persons = [
            {"firstName": "Bill", "lastName": "Gates"},
            {"firstName": "Steve", "lastName": "Jobs"},
        ]
        result = filter_persons(persons, "firstName", "Bill")
        assert result == [{"firstName": "Bill", "lastName": "Gates"}]

    def test_no_match(self):
        persons = [{"firstName": "Bill", "lastName": "Gates"}]
        assert filter_persons(persons, "firstName", "Jeff") == []

    def test_empty_list(self):
        assert filter_persons([], "firstName", "Bill") == []

    def test_none_entries_skipped(self):
        persons = [None, {"firstName": "Bill", "lastName": "Gates"}, None]
        result = filter_persons(persons, "firstName", "Bill")
        assert result == [{"firstName": "Bill", "lastName": "Gates"}]

    def test_multiple_matches(self):
        persons = [
            {"firstName": "Bill", "lastName": "A"},
            {"firstName": "Bill", "lastName": "B"},
        ]
        result = filter_persons(persons, "firstName", "Bill")
        assert len(result) == 2

    def test_filter_by_last_name(self):
        persons = [
            {"firstName": "A", "lastName": "Smith"},
            {"firstName": "B", "lastName": "Jones"},
        ]
        result = filter_persons(persons, "lastName", "Smith")
        assert result == [{"firstName": "A", "lastName": "Smith"}]
