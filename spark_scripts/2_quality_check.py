import argparse
import sys
from datetime import datetime
import pyspark.sql.functions as F
from pyspark.sql.window import Window  # Phục vụ tính toán Dedup
from pyspark.sql import SparkSession

# Import Great Expectations cho PySpark
import great_expectations as gx
from great_expectations.dataset.sparkdf_dataset import SparkDFDataset

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--hour", required=True)
    args = parser.parse_args()

    # 1. Khởi tạo Spark Session tích hợp Delta Lake
    spark = (
        SparkSession.builder.appName(f"QC_GX_6Dimensions_{args.date}_{args.hour}")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.hive.metastore.uris", "thrift://hive-metastore:9083")
        .getOrCreate()
    )

    input_path = "s3a://bronze/mdt_raw/"
    clean_path = "s3a://silver/mdt_clean/"
    dirty_path = "s3a://silver/dirty_data/" 
    report_path = "s3a://silver/quality_report/"

    print(f" Khởi động Động cơ Kiểm định Data Quality thực tế bằng GREAT EXPECTATIONS...")

    try:
        df = spark.read.format("delta").load(input_path) \
                 .filter((F.col("date") == args.date) & (F.col("hour") == args.hour))
    except Exception as e:
        print(f" Không tìm thấy bảng Delta tại {input_path}. Luồng dừng an toàn.")
        sys.exit(0)

    total_raw_records = df.count()
    if total_raw_records == 0:
        print(" Phân vùng trống. Không có dữ liệu để đánh giá.")
        sys.exit(0)

    # =================================================================================
    # SỬA LỖI ĐOẠN NÀY: BỔ SUNG LAT/LNG VÀO COMPOSITE KEY ĐỂ TRÁNH MẤT DATA CA 00
    # =================================================================================
    unique_columns = ["imsi", "time_ms", "lat", "lng", "gcell_code", "nr_rsrp", "nr_rsrq"]
    
    # Vì phân vùng theo toàn bộ các cột, các hàng trong một partition đã giống hệt nhau 100%
    # Ta sử dụng F.lit(1) để tối ưu tốc độ sắp xếp của Spark
    window_spec = Window.partitionBy(unique_columns).orderBy(F.lit(1))
    df_with_rn = df.withColumn("rn", F.row_number().over(window_spec))

    # Đếm chính xác số lượng hàng trùng lặp vật lý (bản ghi nhân bản lỗi hệ thống)
    duplicate_count = df_with_rn.filter(F.col("rn") > 1).count()
    pct_dup = (duplicate_count / total_raw_records) * 100 if total_raw_records > 0 else 0.0

    # =================================================================================
    # BỘ LUẬT GREAT EXPECTATIONS (GX SUITE)
    # =================================================================================
    gx_df = SparkDFDataset(df)

    # CHIỀU 1: Completeness
    gx_df.expect_column_values_to_not_be_null(column="lat", mostly=0.95)
    gx_df.expect_column_values_to_not_be_null(column="lng", mostly=0.95)
    gx_df.expect_column_values_to_not_be_null(column="gcell_code", mostly=1.0)
    gx_df.expect_column_value_lengths_to_be_between(column="gcell_code", min_value=1, mostly=1.0)

    # CHIỀU 2: Validity
    gx_df.expect_column_values_to_be_between(column="nr_rsrp", min_value=-140, max_value=-44, mostly=0.98)
    gx_df.expect_column_values_to_be_between(column="nr_rsrq", min_value=-20, max_value=-3, mostly=0.98)

    # CHIỀU 3: Accuracy
    gx_df.expect_column_values_to_be_between(column="lat", min_value=8.5, max_value=23.4, mostly=0.95)
    gx_df.expect_column_values_to_be_between(column="lng", min_value=102.1, max_value=109.5, mostly=0.95)
    gx_df.expect_column_values_to_not_be_in_set(column="lat", value_set=[0.0], mostly=0.95)

    # CHIỀU 4: Consistency
    expected_date_hour = f"{args.date}-{args.hour}"
    gx_df.expect_column_values_to_be_in_set(column="date_hour", value_set=[expected_date_hour], mostly=1.0)

    # CHIỀU 5: Uniqueness (Điều chỉnh ngưỡng mostly phù hợp với tập key mới)
    gx_df.expect_compound_columns_to_be_unique(column_list=unique_columns, mostly=0.98)

    # =================================================================================
    # THỰC THI KIỂM ĐỊNH VÀ TRÍCH XUẤT ĐIỂM DQ TỪ GX
    # =================================================================================
    validation_result = gx_df.validate()
    
    statistics = validation_result["statistics"]
    success_rate = statistics["success_percent"]
    is_passed = validation_result["success"]
    
    failed_expectations_count = statistics["unsuccessful_expectations"]
    evaluated_expectations_count = statistics["evaluated_expectations"]

    print(f"\n=== BÁO CÁO CHẤT LƯỢNG DỮ LIỆU THỰC TẾ (GX PRODUCTION) ===")
    print(f" [Tổng bản ghi] : {total_raw_records}")
    print(f" [Trùng lặp thực tế] : {duplicate_count} hàng ({pct_dup:.2f}%)")
    print(f" [Điểm DQ (GX Rule Score)] : {success_rate:.2f}%")
    print(f" [Tổng số luật] : {evaluated_expectations_count} luật (Vi phạm ngưỡng: {failed_expectations_count})")
    print(f"--------------------------------------------------\n")

    # =================================================================================
    # PHÂN LOẠI VÀ CHẮN RÁC QUA TẦNG SILVER
    # =================================================================================
    clean_cond = (
        F.col("lat").isNotNull() & F.col("lng").isNotNull() & (F.col("lat") != 0.0) &
        F.col("lat").between(8.5, 23.4) & F.col("lng").between(102.1, 109.5) &
        F.col("nr_rsrp").between(-140, -44) & F.col("nr_rsrq").between(-20, -3) &
        (F.col("date_hour") == expected_date_hour) &
        (F.col("rn") == 1) # Giờ đây đã an toàn, giữ lại toàn bộ điểm đo địa lý thực tế
    )

    clean_df = df_with_rn.filter(clean_cond).drop("rn")
    dirty_df = df_with_rn.filter(~clean_cond).drop("rn")

    clean_count = clean_df.count()
    dirty_count = dirty_df.count()

    # GHI DỮ LIỆU ĐỒNG BỘ XUỐNG DELTA LAKE (IDEMPOTENT)
    replace_condition = f"date = '{args.date}' AND hour = '{args.hour}'"
    clean_df.withColumn("processed_at", F.current_timestamp()).write.format("delta").mode("overwrite").option("replaceWhere", replace_condition).partitionBy("date", "hour").save(clean_path)
    dirty_df.withColumn("processed_at", F.current_timestamp()).write.format("delta").mode("overwrite").option("replaceWhere", replace_condition).partitionBy("date", "hour").save(dirty_path)

    # =================================================================================
    # LƯU BÁO CÁO AUDIT ĐỂ ĐẨY LÊN POSTGRES/DASHBOARD VẼ CHART
    # =================================================================================
    report_data = [
        (args.date, args.hour, total_raw_records, duplicate_count, clean_count, dirty_count, 
         float(success_rate), int(evaluated_expectations_count), int(failed_expectations_count), bool(is_passed), datetime.now())
    ]
    schema = """date string, hour string, total_raw_records long, duplicate_count long, clean_count long, dirty_count long, 
                gx_success_rate double, gx_total_rules long, gx_failed_rules long, gx_is_passed boolean, created_at timestamp"""
    
    report_df = spark.createDataFrame(report_data, schema=schema)
    report_df.write.format("delta").mode("overwrite").option("replaceWhere", replace_condition).partitionBy("date", "hour").save(report_path)

    # =================================================================================
    # NGẮT TỰ ĐỘNG KHẨN CẤP (THRESHOLD BLOCKER)
    # =================================================================================
    THRESHOLD_SCORE = 80.0 
    if success_rate < THRESHOLD_SCORE:
        raise ValueError(f" CRITICAL DQ BLOCKER: Chất lượng lô dữ liệu giảm sút nghiêm trọng vượt ngưỡng an toàn ({success_rate:.2f}% < {THRESHOLD_SCORE}%). Luồng xử lý bị ngắt để bảo vệ Data Warehouse!")

    print(" Task 2: Quy trình kiểm định chất lượng & Khử trùng lặp hoàn tất xuất sắc!")

if __name__ == "__main__":
    main()