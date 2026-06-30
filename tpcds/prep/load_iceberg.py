"""
Load SF=1 TPC-DS .dat files into Spark Iceberg (iceberg.tpcds_sf1).
Usage: spark-submit ... load_iceberg.py [--table TABLE] [--dat-dir /tmp/tpcds_raw/sf1_merged]
"""
import sys, re, argparse
from pyspark.sql import SparkSession
from pyspark.sql.types import *

# TPC-DS column types by table (derived from Iceberg DDL)
SCHEMAS = {
    "call_center": "cc_call_center_sk BIGINT, cc_call_center_id STRING, cc_rec_start_date DATE, cc_rec_end_date DATE, cc_closed_date_sk BIGINT, cc_open_date_sk BIGINT, cc_name STRING, cc_class STRING, cc_employees INT, cc_sq_ft INT, cc_hours STRING, cc_manager STRING, cc_mkt_id INT, cc_mkt_class STRING, cc_mkt_desc STRING, cc_market_manager STRING, cc_division INT, cc_division_name STRING, cc_company INT, cc_company_name STRING, cc_street_number STRING, cc_street_name STRING, cc_street_type STRING, cc_suite_number STRING, cc_city STRING, cc_county STRING, cc_state STRING, cc_zip STRING, cc_country STRING, cc_gmt_offset DECIMAL(5,2), cc_tax_percentage DECIMAL(5,2)",
    "catalog_page": "cp_catalog_page_sk BIGINT, cp_catalog_page_id STRING, cp_start_date_sk BIGINT, cp_end_date_sk BIGINT, cp_department STRING, cp_catalog_number INT, cp_catalog_page_number INT, cp_description STRING, cp_type STRING",
    "catalog_returns": "cr_returned_date_sk BIGINT, cr_returned_time_sk BIGINT, cr_item_sk BIGINT, cr_refunded_customer_sk BIGINT, cr_refunded_cdemo_sk BIGINT, cr_refunded_hdemo_sk BIGINT, cr_refunded_addr_sk BIGINT, cr_returning_customer_sk BIGINT, cr_returning_cdemo_sk BIGINT, cr_returning_hdemo_sk BIGINT, cr_returning_addr_sk BIGINT, cr_call_center_sk BIGINT, cr_catalog_page_sk BIGINT, cr_ship_mode_sk BIGINT, cr_warehouse_sk BIGINT, cr_reason_sk BIGINT, cr_order_number BIGINT, cr_return_quantity INT, cr_return_amount DECIMAL(7,2), cr_return_tax DECIMAL(7,2), cr_return_amt_inc_tax DECIMAL(7,2), cr_fee DECIMAL(7,2), cr_return_ship_cost DECIMAL(7,2), cr_refunded_cash DECIMAL(7,2), cr_reversed_charge DECIMAL(7,2), cr_store_credit DECIMAL(7,2), cr_net_loss DECIMAL(7,2)",
    "catalog_sales": "cs_sold_date_sk BIGINT, cs_sold_time_sk BIGINT, cs_ship_date_sk BIGINT, cs_bill_customer_sk BIGINT, cs_bill_cdemo_sk BIGINT, cs_bill_hdemo_sk BIGINT, cs_bill_addr_sk BIGINT, cs_ship_customer_sk BIGINT, cs_ship_cdemo_sk BIGINT, cs_ship_hdemo_sk BIGINT, cs_ship_addr_sk BIGINT, cs_call_center_sk BIGINT, cs_catalog_page_sk BIGINT, cs_ship_mode_sk BIGINT, cs_warehouse_sk BIGINT, cs_item_sk BIGINT, cs_promo_sk BIGINT, cs_order_number BIGINT, cs_quantity INT, cs_wholesale_cost DECIMAL(7,2), cs_list_price DECIMAL(7,2), cs_sales_price DECIMAL(7,2), cs_ext_discount_amt DECIMAL(7,2), cs_ext_sales_price DECIMAL(7,2), cs_ext_wholesale_cost DECIMAL(7,2), cs_ext_list_price DECIMAL(7,2), cs_ext_tax DECIMAL(7,2), cs_coupon_amt DECIMAL(7,2), cs_ext_ship_cost DECIMAL(7,2), cs_net_paid DECIMAL(7,2), cs_net_paid_inc_tax DECIMAL(7,2), cs_net_paid_inc_ship DECIMAL(7,2), cs_net_paid_inc_ship_tax DECIMAL(7,2), cs_net_profit DECIMAL(7,2)",
    "customer": "c_customer_sk BIGINT, c_customer_id STRING, c_current_cdemo_sk BIGINT, c_current_hdemo_sk BIGINT, c_current_addr_sk BIGINT, c_first_shipto_date_sk BIGINT, c_first_sales_date_sk BIGINT, c_salutation STRING, c_first_name STRING, c_last_name STRING, c_preferred_cust_flag STRING, c_birth_day INT, c_birth_month INT, c_birth_year INT, c_birth_country STRING, c_login STRING, c_email_address STRING, c_last_review_date_sk BIGINT",
    "customer_address": "ca_address_sk BIGINT, ca_address_id STRING, ca_street_number STRING, ca_street_name STRING, ca_street_type STRING, ca_suite_number STRING, ca_city STRING, ca_county STRING, ca_state STRING, ca_zip STRING, ca_country STRING, ca_gmt_offset DECIMAL(5,2), ca_location_type STRING",
    "customer_demographics": "cd_demo_sk BIGINT, cd_gender STRING, cd_marital_status STRING, cd_education_status STRING, cd_purchase_estimate INT, cd_credit_rating STRING, cd_dep_count INT, cd_dep_employed_count INT, cd_dep_college_count INT",
    "date_dim": "d_date_sk BIGINT, d_date_id STRING, d_date DATE, d_month_seq INT, d_week_seq INT, d_quarter_seq INT, d_year INT, d_dow INT, d_moy INT, d_dom INT, d_qoy INT, d_fy_year INT, d_fy_quarter_seq INT, d_fy_week_seq INT, d_day_name STRING, d_quarter_name STRING, d_holiday STRING, d_weekend STRING, d_following_holiday STRING, d_first_dom INT, d_last_dom INT, d_same_day_ly INT, d_same_day_lq INT, d_current_day STRING, d_current_week STRING, d_current_month STRING, d_current_quarter STRING, d_current_year STRING",
    "household_demographics": "hd_demo_sk BIGINT, hd_income_band_sk BIGINT, hd_buy_potential STRING, hd_dep_count INT, hd_vehicle_count INT",
    "income_band": "ib_income_band_sk BIGINT, ib_lower_bound INT, ib_upper_bound INT",
    "inventory": "inv_date_sk BIGINT, inv_item_sk BIGINT, inv_warehouse_sk BIGINT, inv_quantity_on_hand INT",
    "item": "i_item_sk BIGINT, i_item_id STRING, i_rec_start_date DATE, i_rec_end_date DATE, i_item_desc STRING, i_current_price DECIMAL(7,2), i_wholesale_cost DECIMAL(7,2), i_brand_id INT, i_brand STRING, i_class_id INT, i_class STRING, i_category_id INT, i_category STRING, i_manufact_id INT, i_manufact STRING, i_size STRING, i_formulation STRING, i_color STRING, i_units STRING, i_container STRING, i_manager_id INT, i_product_name STRING",
    "promotion": "p_promo_sk BIGINT, p_promo_id STRING, p_start_date_sk BIGINT, p_end_date_sk BIGINT, p_item_sk BIGINT, p_cost DECIMAL(15,2), p_response_target INT, p_promo_name STRING, p_channel_dmail STRING, p_channel_email STRING, p_channel_catalog STRING, p_channel_tv STRING, p_channel_radio STRING, p_channel_press STRING, p_channel_event STRING, p_channel_demo STRING, p_channel_details STRING, p_purpose STRING, p_discount_active STRING",
    "reason": "r_reason_sk BIGINT, r_reason_id STRING, r_reason_desc STRING",
    "ship_mode": "sm_ship_mode_sk BIGINT, sm_ship_mode_id STRING, sm_type STRING, sm_code STRING, sm_carrier STRING, sm_contract STRING",
    "store": "s_store_sk BIGINT, s_store_id STRING, s_rec_start_date DATE, s_rec_end_date DATE, s_closed_date_sk BIGINT, s_store_name STRING, s_number_employees INT, s_floor_space INT, s_hours STRING, s_manager STRING, s_market_id INT, s_geography_class STRING, s_market_desc STRING, s_market_manager STRING, s_division_id INT, s_division_name STRING, s_company_id INT, s_company_name STRING, s_street_number STRING, s_street_name STRING, s_street_type STRING, s_suite_number STRING, s_city STRING, s_county STRING, s_state STRING, s_zip STRING, s_country STRING, s_gmt_offset DECIMAL(5,2), s_tax_precentage DECIMAL(5,2)",
    "store_returns": "sr_returned_date_sk BIGINT, sr_return_time_sk BIGINT, sr_item_sk BIGINT, sr_customer_sk BIGINT, sr_cdemo_sk BIGINT, sr_hdemo_sk BIGINT, sr_addr_sk BIGINT, sr_store_sk BIGINT, sr_reason_sk BIGINT, sr_ticket_number BIGINT, sr_return_quantity INT, sr_return_amt DECIMAL(7,2), sr_return_tax DECIMAL(7,2), sr_return_amt_inc_tax DECIMAL(7,2), sr_fee DECIMAL(7,2), sr_return_ship_cost DECIMAL(7,2), sr_refunded_cash DECIMAL(7,2), sr_reversed_charge DECIMAL(7,2), sr_store_credit DECIMAL(7,2), sr_net_loss DECIMAL(7,2)",
    "store_sales": "ss_sold_date_sk BIGINT, ss_sold_time_sk BIGINT, ss_item_sk BIGINT, ss_customer_sk BIGINT, ss_cdemo_sk BIGINT, ss_hdemo_sk BIGINT, ss_addr_sk BIGINT, ss_store_sk BIGINT, ss_promo_sk BIGINT, ss_ticket_number BIGINT, ss_quantity INT, ss_wholesale_cost DECIMAL(7,2), ss_list_price DECIMAL(7,2), ss_sales_price DECIMAL(7,2), ss_ext_discount_amt DECIMAL(7,2), ss_ext_sales_price DECIMAL(7,2), ss_ext_wholesale_cost DECIMAL(7,2), ss_ext_list_price DECIMAL(7,2), ss_ext_tax DECIMAL(7,2), ss_coupon_amt DECIMAL(7,2), ss_net_paid DECIMAL(7,2), ss_net_paid_inc_tax DECIMAL(7,2), ss_net_profit DECIMAL(7,2)",
    "time_dim": "t_time_sk BIGINT, t_time_id STRING, t_time INT, t_hour INT, t_minute INT, t_second INT, t_am_pm STRING, t_shift STRING, t_sub_shift STRING, t_meal_time STRING",
    "warehouse": "w_warehouse_sk BIGINT, w_warehouse_id STRING, w_warehouse_name STRING, w_warehouse_sq_ft INT, w_street_number STRING, w_street_name STRING, w_street_type STRING, w_suite_number STRING, w_city STRING, w_county STRING, w_state STRING, w_zip STRING, w_country STRING, w_gmt_offset DECIMAL(5,2)",
    "web_page": "wp_web_page_sk BIGINT, wp_web_page_id STRING, wp_rec_start_date DATE, wp_rec_end_date DATE, wp_creation_date_sk BIGINT, wp_access_date_sk BIGINT, wp_autogen_flag STRING, wp_customer_sk BIGINT, wp_url STRING, wp_type STRING, wp_char_count INT, wp_link_count INT, wp_image_count INT, wp_max_ad_count INT",
    "web_returns": "wr_returned_date_sk BIGINT, wr_returned_time_sk BIGINT, wr_item_sk BIGINT, wr_refunded_customer_sk BIGINT, wr_refunded_cdemo_sk BIGINT, wr_refunded_hdemo_sk BIGINT, wr_refunded_addr_sk BIGINT, wr_returning_customer_sk BIGINT, wr_returning_cdemo_sk BIGINT, wr_returning_hdemo_sk BIGINT, wr_returning_addr_sk BIGINT, wr_web_page_sk BIGINT, wr_reason_sk BIGINT, wr_order_number BIGINT, wr_return_quantity INT, wr_return_amt DECIMAL(7,2), wr_return_tax DECIMAL(7,2), wr_return_amt_inc_tax DECIMAL(7,2), wr_fee DECIMAL(7,2), wr_return_ship_cost DECIMAL(7,2), wr_refunded_cash DECIMAL(7,2), wr_reversed_charge DECIMAL(7,2), wr_account_credit DECIMAL(7,2), wr_net_loss DECIMAL(7,2)",
    "web_sales": "ws_sold_date_sk BIGINT, ws_sold_time_sk BIGINT, ws_ship_date_sk BIGINT, ws_item_sk BIGINT, ws_bill_customer_sk BIGINT, ws_bill_cdemo_sk BIGINT, ws_bill_hdemo_sk BIGINT, ws_bill_addr_sk BIGINT, ws_ship_customer_sk BIGINT, ws_ship_cdemo_sk BIGINT, ws_ship_hdemo_sk BIGINT, ws_ship_addr_sk BIGINT, ws_web_page_sk BIGINT, ws_web_site_sk BIGINT, ws_ship_mode_sk BIGINT, ws_warehouse_sk BIGINT, ws_promo_sk BIGINT, ws_order_number BIGINT, ws_quantity INT, ws_wholesale_cost DECIMAL(7,2), ws_list_price DECIMAL(7,2), ws_sales_price DECIMAL(7,2), ws_ext_discount_amt DECIMAL(7,2), ws_ext_sales_price DECIMAL(7,2), ws_ext_wholesale_cost DECIMAL(7,2), ws_ext_list_price DECIMAL(7,2), ws_ext_tax DECIMAL(7,2), ws_coupon_amt DECIMAL(7,2), ws_ext_ship_cost DECIMAL(7,2), ws_net_paid DECIMAL(7,2), ws_net_paid_inc_tax DECIMAL(7,2), ws_net_paid_inc_ship DECIMAL(7,2), ws_net_paid_inc_ship_tax DECIMAL(7,2), ws_net_profit DECIMAL(7,2)",
    "web_site": "web_site_sk BIGINT, web_site_id STRING, web_rec_start_date DATE, web_rec_end_date DATE, web_name STRING, web_open_date_sk BIGINT, web_close_date_sk BIGINT, web_class STRING, web_manager STRING, web_mkt_id INT, web_mkt_class STRING, web_mkt_desc STRING, web_market_manager STRING, web_company_id INT, web_company_name STRING, web_street_number STRING, web_street_name STRING, web_street_type STRING, web_suite_number STRING, web_city STRING, web_county STRING, web_state STRING, web_zip STRING, web_country STRING, web_gmt_offset DECIMAL(5,2), web_tax_percentage DECIMAL(5,2)",
}

def parse_ddl_schema(ddl_str):
    """Parse 'col TYPE, col TYPE' DDL string into Spark DDL schema."""
    return ddl_str  # Spark accepts this DDL format directly via spark.createDataFrame schema


def ensure_tables(spark, ns):
    """Create the namespace in the CURRENT `iceberg` catalog (Gravitino REST,
    s3://stackie/lakehouse/iceberg). Tables themselves are made by load_table's
    createOrReplace, so any SF lands in the live catalog the platform benchmark +
    smoke runner use (the old June-1 s3a://tpcds Hadoop catalog is stranded)."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS iceberg.{ns}")


def load_table(spark, tname, dat_dir, ns, codec="zstd"):
    if tname not in SCHEMAS:
        print(f"SKIP {tname}: no schema defined", flush=True)
        return
    dat_path = f"{dat_dir}/{tname}.dat"
    try:
        df = (spark.read.format("csv")
              .option("sep", "|")
              .option("nullValue", "")
              .option("dateFormat", "yyyy-MM-dd")
              .schema(SCHEMAS[tname])
              .load(dat_path))
        # coalesce(1): one writer task -> avoids concurrent RustFS/Gravitino commit
        # contention (the "Lost task" failures). createOrReplace = atomic, idempotent
        # full reload (no separate CREATE/DELETE).
        # Explicit Parquet codec (the codec-controlled storage rebench): without this the
        # writer uses Spark's default (zstd). ZSTD is pinned to level 3 to match the
        # "ZSTD-3" figure label (and the Parquet default level).
        writer = (df.coalesce(1).writeTo(f"iceberg.{ns}.{tname}").using("iceberg")
                  .tableProperty("write.parquet.compression-codec", codec))
        if codec == "zstd":
            writer = writer.tableProperty("write.parquet.compression-level", "3")
        writer.createOrReplace()
        rows = spark.sql(f"SELECT count(*) FROM iceberg.{ns}.{tname}").collect()[0][0]
        print(f"OK {tname} rows={rows}", flush=True)
    except Exception as e:
        print(f"ERR {tname}: {str(e)[:400]}", flush=True)


def main():
    ap = argparse.ArgumentParser(description="load TPC-DS .dat into the current Iceberg catalog")
    ap.add_argument("--sf", type=int, default=1, help="scale factor (sets namespace + default dat-dir)")
    ap.add_argument("--namespace", default=None, help="override iceberg namespace (default tpcds_sf<SF>)")
    ap.add_argument("--table", default=None)
    ap.add_argument("--dat-dir", default=None, help="default /tmp/tpcds_raw/sf<SF>_merged")
    ap.add_argument("--codec", default="zstd", choices=["lz4", "zstd", "snappy", "gzip"],
                    help="Parquet compression codec (zstd pinned to level 3)")
    args = ap.parse_args()
    ns = args.namespace or f"tpcds_sf{args.sf}"
    dat_dir = args.dat_dir or f"/tmp/tpcds_raw/sf{args.sf}_merged"

    spark = SparkSession.builder.appName(f"load_iceberg_tpcds_sf{args.sf}_{args.codec}").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

    ensure_tables(spark, ns)
    tables = [args.table] if args.table else list(SCHEMAS.keys())
    for t in tables:
        load_table(spark, t, dat_dir, ns, codec=args.codec)

    print("LOAD_DONE", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
