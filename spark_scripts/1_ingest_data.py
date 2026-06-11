import argparse
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit 
import pyspark.sql.functions as F

from pyspark.sql.types import StructType, StructField, StringType, DoubleType 
def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--hour", required=True)
    args = parser.parse_args()

    # 1. Cấu hình Spark Session kết hợp Delta Lake
    spark = (
        SparkSession.builder.appName(f"Ingest_{args.date}_{args.hour}")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Kích hoạt Delta Extension và Catalog
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    # 2. Định nghĩa đường dẫn gốc (Hadong Data File)
    input_path = f"s3a://landingzone/hadong_mdt_data_{args.date}-{args.hour}.csv"
    output_path = "s3a://bronze/mdt_raw/"

    # 3. ĐỌC DỮ LIỆU ĐỘNG (DYNAMIC SCHEMA EVOLUTION)
    # KHÔNG truyền schema cứng, bốc toàn bộ 100% cột hiện có trong file CSV lên dưới dạng String
    raw_df = spark.read.csv(input_path, header=True)
    
    # Kiểm tra file rỗng để bảo vệ pipeline không bị fail vô duyên
    if len(raw_df.columns) == 0:
        print(f" Ca xử lý {args.date} - {args.hour}: File trống hoặc sai định dạng cấu trúc CSV.")
        sys.exit(0)

    # Định nghĩa các trường cốt lõi bắt buộc phải ép kiểu chính xác (bảo vệ logic tính toán của File 2, 3, 4)
    core_casts = [
        F.col("imsi").cast("string"),
        F.col("time_ms").cast("double"), # Xử lý mượt định dạng khoa học 1.77E+12 và số nguyên dài
        F.col("lat").cast("double"),
        F.col("lng").cast("double"),
        F.col("nr_rsrp").cast("double"), # Chấp nhận cả số nguyên -88 và số thập phân -84.0
        F.col("nr_rsrq").cast("double"),
        F.col("gcell_code").cast("string")
    ]
    
    # Danh sách tên các cột cốt lõi để đối chiếu
    core_col_names = ["imsi", "time_ms", "lat", "lng", "nr_rsrp", "nr_rsrq", "gcell_code"]
    
    #  MẸO KIẾN TRÚC: Tự động phát hiện các cột "lạ" mới tiến hóa (ví dụ sau này thêm nr_sinr, rs_codec...)
    evolution_cols = [F.col(c) for c in raw_df.columns if c not in core_col_names]
    
    # Gộp chung: Cột cốt lõi đã được ép kiểu + Các cột mới tiến hóa tự động giữ nguyên kiểu String
    df_dynamic = raw_df.select(core_casts + evolution_cols)

    # 4. Đẩy thêm date, hour và tự động sinh cột date_hour động thống nhất
    df_with_partitions = df_dynamic.withColumn("date", F.lit(args.date)) \
                                   .withColumn("hour", F.lit(args.hour)) \
                                   .withColumn("date_hour", F.lit(f"{args.date}-{args.hour}"))

    # 5. GHI DỮ LIỆU ĐỒNG BỘ VÀ KÍCH HOẠT TIẾN HÓA LƯỢC ĐỒ (MERGE SCHEMA)
    replace_condition = f"date = '{args.date}' AND hour = '{args.hour}'"
    
    df_with_partitions.write \
        .format("delta") \
        .mode("overwrite") \
        .option("replaceWhere", replace_condition) \
        .option("mergeSchema", "true") \
        .partitionBy("date", "hour") \
        .save(output_path)
    
    print(f" 🎯 Task 1: Ingest batch {args.date} - {args.hour} DONE chuẩn Enterprise với Dynamic Schema Evolution!")

if __name__ == "__main__":
    main()