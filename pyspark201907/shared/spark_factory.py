"""
Factory helpers for creating Spark sessions and contexts.

Centralises the boilerplate that was previously copy-pasted in every script.
"""
from pyspark import SparkConf, SparkContext
from pyspark.sql import SparkSession


def create_spark_session(app_name, config=None):
    """Return a SparkSession, optionally applying extra config key/value pairs.

    Parameters
    ----------
    app_name : str
        Application name visible in the Spark UI.
    config : dict | None
        Optional ``{key: value}`` pairs forwarded to
        ``SparkSession.builder.config``.
    """
    builder = SparkSession.builder.appName(app_name)
    for k, v in (config or {}).items():
        builder = builder.config(k, v)
    return builder.getOrCreate()


def create_spark_context(app_name, master="local[2]"):
    """Return a SparkContext with the given app name and master URL.

    Parameters
    ----------
    app_name : str
        Application name visible in the Spark UI.
    master : str
        Spark master URL (default ``"local[2]"``).
    """
    conf = SparkConf().setMaster(master).setAppName(app_name)
    return SparkContext(conf=conf)
