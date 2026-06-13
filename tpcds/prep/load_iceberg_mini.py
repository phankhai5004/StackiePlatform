"""
Load 3 key TPC-DS tables into Iceberg for smoke testing.
Run via spark-submit after DDL is applied.
Tables: store_sales, date_dim, item (covers most OLAP queries).
Usage: spark-submit ... load_iceberg_mini.py [--dat-dir /tmp/tpcds_raw/sf1_merged]
"""
import argparse, time
from pyspark.sql import SparkSession

MINI_TABLES = {
    "store_sales": "ss_sold_date_sk BIGINT, ss_sold_time_sk BIGINT, ss_item_sk BIGINT, ss_customer_sk BIGINT, ss_cdemo_sk BIGINT, ss_hdemo_sk BIGINT, ss_addr_sk BIGINT, ss_store_sk BIGINT, ss_promo_sk BIGINT, ss_ticket_number BIGINT, ss_quantity INT, ss_wholesale_cost DECIMAL(7,2), ss_list_price DECIMAL(7,2), ss_sales_price DECIMAL(7,2), ss_ext_discount_amt DECIMAL(7,2), ss_ext_sales_price DECIMAL(7,2), ss_ext_wholesale_cost DECIMAL(7,2), ss_ext_list_price DECIMAL(7,2), ss_ext_tax DECIMAL(7,2), ss_coupon_amt DECIMAL(7,2), ss_net_paid DECIMAL(7,2), ss_net_paid_inc_tax DECIMAL(7,2), ss_net_profit DECIMAL(7,2)",
    "date_dim": "d_date_sk BIGINT, d_date_id STRING, d_date DATE, d_month_seq INT, d_week_seq INT, d_quarter_seq INT, d_year INT, d_dow INT, d_moy INT, d_dom INT, d_qoy INT, d_fy_year INT, d_fy_quarter_seq INT, d_fy_week_seq INT, d_day_name STRING, d_quarter_name STRING, d_holiday STRING, d_weekend STRING, d_following_holiday STRING, d_first_dom INT, d_last_dom INT, d_same_day_ly INT, d_same_day_lq INT, d_current_day STRING, d_current_week STRING, d_current_month STRING, d_current_quarter STRING, d_current_year STRING",
    "item": "i_item_sk BIGINT, i_item_id STRING, i_rec_start_date DATE, i_rec_end_date DATE, i_item_desc STRING, i_current_price DECIMAL(7,2), i_wholesale_cost DECIMAL(7,2), i_brand_id INT, i_brand STRING, i_class_id INT, i_class STRING, i_category_id INT, i_category STRING, i_manufact_id INT, i_manufact STRING, i_size STRING, i_formulation STRING, i_color STRING, i_units STRING, i_container STRING, i_manager_id INT, i_product_name STRING",
}


def load_table(spark, tname, schema_ddl, dat_dir):
    dat_path = f"{dat_dir}/{tname}.dat"
    import re as _re
    cols = [tok.strip().split()[0] for tok in _re.split(r',\s*(?![^(]*\))', schema_ddl)]
    t0 = time.time()
    try:
        df = (spark.read.format("csv")
              .option("sep", "|")
              .option("nullValue", "")
              .option("dateFormat", "yyyy-MM-dd")
              .schema(schema_ddl)
              .load(dat_path))
        # schema() auto-drops extra trailing column from |
        df.createOrReplaceTempView(f"src_{tname}")
        cols_sql = ", ".join(cols)
        spark.sql(f"INSERT INTO iceberg.tpcds_sf1.{tname} SELECT {cols_sql} FROM src_{tname}")
        cnt = spark.sql(f"SELECT count(*) FROM iceberg.tpcds_sf1.{tname}").collect()[0][0]
        print(f"OK {tname} rows={cnt} t={time.time()-t0:.1f}s", flush=True)
    except Exception as e:
        print(f"ERR {tname}: {str(e)[:200]}", flush=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dat-dir", default="/tmp/tpcds_raw/sf1_merged")
    ap.add_argument("--tables", default=",".join(MINI_TABLES))
    args = ap.parse_args()

    spark = SparkSession.builder.appName("iceberg_load_mini").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    tables = args.tables.split(",")
    for t in tables:
        if t in MINI_TABLES:
            load_table(spark, t, MINI_TABLES[t], args.dat_dir)
        else:
            print(f"SKIP {t}: not in MINI_TABLES", flush=True)

    print("LOAD_DONE", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
