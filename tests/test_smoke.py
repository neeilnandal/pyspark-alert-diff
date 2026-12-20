def test_spark_session_runs(spark):
    df = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "label"])
    assert df.count() == 2
