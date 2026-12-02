"""Print a summary of silver/gold tables (run inside the streaming image: make inspect)."""

from pyspark.sql import functions as F

from agrosense.sparkutil import spark_session

spark = spark_session("agrosense-inspect")
spark.sparkContext.setLogLevel("ERROR")
silver = spark.read.parquet("s3a://silver/sensors")
print("silver rows:", silver.count(), "sensors:", silver.select("sensor_id").distinct().count())
silver.select(
    "sensor_id", "event_time", "vw_30_raw", "vw_30", "vw_30_flag", "vw_30_imp", "n_missing", "n_faults", "imputed", "quality_score"
).where("vw_30_flag > 0").show(5, truncate=False)
silver.groupBy().agg(
    *[F.avg((F.col(f"{m}_imp") > 0).cast("int")).alias(f"imp_{m}") for m in ("vw_30", "t_30", "vw_150")], F.avg("quality_score").alias("q")
).show()
for s in ("7d", "30d"):
    g = spark.read.parquet(f"s3a://gold/features_{s}")
    d = g.select(
        F.min("window_start"),
        F.max("window_end"),
        F.count("*").alias("n"),
        F.countDistinct("parcel_id").alias("parcels"),
        F.expr("percentile(datediff(window_end, window_start), 0.5)").alias("len_days"),
    )
    print(f"gold {s}: {len(g.columns)} columns")
    d.show(truncate=False)
    g.select(
        "parcel_id",
        "window_start",
        "window_end",
        f"vw_30_mean_{s}",
        f"vw_30_slope_{s}",
        f"t_30_std_{s}",
        f"gdd_t30_{s}",
        f"missing_rate_{s}",
        f"fault_count_{s}",
        f"imputed_rate_{s}",
        f"quality_mean_{s}",
        f"n_obs_{s}",
    ).orderBy("window_end").show(4, truncate=False)
