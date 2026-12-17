"""Profile Finance corrections before applying them. Prints aggregates only (no row-level data)."""
import argparse

from pyspark.sql import SparkSession, functions as F

from schemas import CORRECTIONS


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default="/home/jovyan/data/dev")
    a = ap.parse_args()
    spark = (SparkSession.builder.appName("check_corrections")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    # enforceSchema=False: a renamed or missing header column stops the job loudly
    c = spark.read.csv(f"{a.data}/corrections/finance_corrections.csv", header=True,
                       schema=CORRECTIONS, enforceSchema=False, mode="FAILFAST")
    print("rows:", c.count())
    print("rows with a missing key or value:",
          c.filter("order_id IS NULL OR line_no IS NULL OR correct_discount_ghs IS NULL").count())

    # repeats: the same order line corrected more than once
    k = c.groupBy("order_id", "line_no").agg(F.count("*").alias("n"),
                                             F.countDistinct("correct_discount_ghs").alias("values"))
    print("distinct order lines:", k.count())
    print("lines corrected more than once:", k.filter("n > 1").count(),
          "| of those with different values:", k.filter("values > 1").count())

    # orphans: corrections with no matching order line in the curated table
    ol = spark.table("lake.kk.order_lines")
    m = k.join(ol, ["order_id", "line_no"], "left")
    print("matched lines:", m.filter("status IS NOT NULL").count(),
          "| orphans (no such order line):", m.filter("status IS NULL").count())

    matched = c.join(ol, ["order_id", "line_no"])
    print("matched by channel:", {r[0]: r[1] for r in matched.groupBy("channel").count().collect()})
    print("matched with a promo code:", matched.filter("promo_code IS NOT NULL").count())
    print("current discount already equal to the correction:",
          matched.filter("discount_ghs = correct_discount_ghs").count())
    print("correction larger than line value:",
          matched.filter("correct_discount_ghs > unit_price_ghs * quantity").count())
    print("negative corrections:", c.filter("correct_discount_ghs < 0").count())
    c.groupBy("reason").count().orderBy(F.desc("count")).show(truncate=False)
    c.groupBy("raised_on").count().orderBy("raised_on").show()
    spark.stop()


if __name__ == "__main__":
    main()