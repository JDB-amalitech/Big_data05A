"""Apply Finance corrections to the whole order_lines table (idempotent: a re-run changes nothing)."""
import argparse

from pyspark.sql import SparkSession

from ingest_month import apply_corrections


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("apply_corrections")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    apply_corrections(spark, a.data)
    spark.sql("""SELECT count(*) AS lines,
                        count(correction_reason) AS corrected_lines,
                        sum(discount_ghs_recorded) AS discount_recorded_ghs,
                        sum(CASE WHEN correction_reason IS NOT NULL THEN discount_ghs END) AS discount_corrected_ghs
                 FROM lake.kk.order_lines""").show()
    spark.stop()


if __name__ == "__main__":
    main()