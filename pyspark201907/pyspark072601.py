"""
@author     ：bai.chenghui
@date       ：Created in 2019/7/26 17:00
@description：
@modified By：
@version:     
"""


def parse_person_record(json_str):
    """Parse a JSON string into a person dict.

    Args:
        json_str: JSON string with firstName and lastName fields

    Returns:
        dict with firstName and lastName keys, or None on parse failure
    """
    import json
    try:
        record = json.loads(json_str)
        return {
            "firstName": record.get("firstName", ""),
            "lastName": record.get("lastName", ""),
        }
    except (json.JSONDecodeError, TypeError):
        return None


def build_select_query(table_name, columns=None):
    """Build a SQL SELECT query string.

    Args:
        table_name: name of the table to query
        columns: list of column names, or None for SELECT *

    Returns:
        SQL query string
    """
    if columns:
        cols = ", ".join(columns)
        return f"SELECT {cols} FROM {table_name}"
    return f"SELECT * FROM {table_name}"


def filter_persons(persons, key, value):
    """Filter a list of person dicts by a key-value match.

    Args:
        persons: list of person dicts
        key: dict key to filter on
        value: value to match

    Returns:
        list of matching person dicts
    """
    return [p for p in persons if p and p.get(key) == value]


def main():
    from pyspark.sql import SparkSession
    spark = SparkSession.builder.appName("Python Spark SQL basic example") \
        .config("spark.some.config.option", "some-value").getOrCreate()
    df = spark.read.json(
        'file:///E:/IdeaProjects/pyspark01/pyspark201907/data/people.json'
    )
    df.createOrReplaceTempView('person')
    query = build_select_query('person')
    sql_df = spark.sql(query)
    sql_df.show()


if __name__ == '__main__':
    main()
