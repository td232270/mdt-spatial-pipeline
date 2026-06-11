import argparse
import sys
import pyspark.sql.functions as F
from pyspark.sql.types import StringType, ArrayType, FloatType
from pyspark.sql import SparkSession
from pyspark.sql.functions import broadcast

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--date", required=True)
    parser.add_argument("--hour", required=True)
    args = parser.parse_args()

    spark = (
        SparkSession.builder.appName(f"MDT_Spatial_Enrichment_{args.date}_{args.hour}")
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
        .config("spark.hadoop.fs.s3a.access.key", "admin")
        .config("spark.hadoop.fs.s3a.secret.key", "password123")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .getOrCreate()
    )

    @F.udf(returnType=StringType())
    def get_h3_index(lat, lon):
        try:
            if lat is None or lon is None: return None
            import h3
            return h3.latlng_to_cell(float(lat), float(lon), 9)
        except Exception: return None

    @F.udf(returnType=ArrayType(FloatType()))
    def get_h3_center(h3_idx):
        try:
            if not h3_idx: return None
            import h3
            lat, lon = h3.cell_to_latlng(h3_idx)
            return [float(lat), float(lon)]
        except Exception: return None

    clean_input = "s3a://silver/mdt_clean/"
    enriched_output = "s3a://silver/mdt_enriched/"

    print(f" Bắt đầu chạy Spatial Enrichment cho batch: {args.date} {args.hour}:00")

    try:
        clean_df = spark.read.format("delta").load(clean_input) \
                        .filter((F.col("date") == args.date) & (F.col("hour") == args.hour)) \
                        .withColumnRenamed("gcell_code", "cell_id") \
                        .withColumn("cell_id", F.upper(F.trim(F.col("cell_id"))))
        if clean_df.count() == 0:
            print(" Không có dữ liệu sạch để làm giàu. Bỏ qua batch này.")
            sys.exit(0)

        # 1. GẮN H3 INDEX
        enriched_df = clean_df.withColumn(
            "h3_index", get_h3_index(F.col("lat"), F.col("lng"))
        ).withColumn(
            "h3_center_coords", get_h3_center(F.col("h3_index"))
        ).withColumn(
            "h3_center_lat", F.col("h3_center_coords")[0]
        ).withColumn(
            "h3_center_lon", F.col("h3_center_coords")[1]
        ).drop("h3_center_coords")

        # 2. JOIN DB TRẠM (ĐÃ CẬP NHẬT TÊN BẢNG VÀ TÊN CỘT)
        cell_db_raw = spark.read.format("jdbc") \
            .option("url", "jdbc:postgresql://postgis-dw:5432/mdt_db") \
            .option("dbtable", "cell_conf_5g_nsa_hadong") \
            .option("user", "postgres").option("password", "postgres").load()
            
        cell_db_df = cell_db_raw.select(
            F.upper(F.trim(F.col("cell_code"))).alias("cell_id"),
            F.col("station_lat").alias("cell_lat"),
            F.col("station_lng").alias("cell_lon") ,
            F.col("bandwidth"),    # Thêm cột bandwidth
            F.col("sector_id"),    # Thêm sector_id để phục vụ drill down
            F.col("sector_code")   # Thêm sector_code đầy đủ thông tin
        )

        joined_df = enriched_df.join(broadcast(cell_db_df), on="cell_id", how="left")

        # 3. TÍNH KHOẢNG CÁCH HAVERSINE (BỎ QUA LẤP TRỐNG NULL)
        R = 6371.0
        df_math = joined_df.withColumn("lat", F.col("lat").cast("double")).withColumn("lng", F.col("lng").cast("double")) \
                           .withColumn("cell_lat", F.col("cell_lat").cast("double")).withColumn("cell_lon", F.col("cell_lon").cast("double"))

        # Nếu cell_lat hoặc cell_lon là null, distance_to_cell_km sẽ tự động là null
        final_df = df_math.withColumn(
            "distance_to_cell_km",
            F.acos(
                F.sin(F.radians(F.col("lat"))) * F.sin(F.radians(F.col("cell_lat"))) + 
                F.cos(F.radians(F.col("lat"))) * F.cos(F.radians(F.col("cell_lat"))) * F.cos(F.radians(F.col("cell_lon") - F.col("lng")))
            ) * R
        )

        # 4. LƯU XUỐNG TẦNG SILVER VÀ CHẠY Z-ORDER
        final_df.write.format("delta").mode("overwrite") \
            .option("replaceWhere", f"date = '{args.date}' AND hour = '{args.hour}'") \
            .partitionBy("date", "hour") \
            .save(enriched_output)
            
        print(f" Đang tối ưu hóa cấu trúc tệp (Z-ORDER) theo h3_index...")
        spark.sql(f"OPTIMIZE delta.`{enriched_output}` WHERE date = '{args.date}' ZORDER BY (h3_index, cell_id)")
            
        print(f" Task 3: Spatial Enrichment hoàn tất. Đã đẩy sang Silver chờ File 4 Aggregation!")

    except Exception as e:
        print(f" Luồng xử lý Stage 3 thất bại: {e}")
        sys.exit(1)

if __name__ == "__main__":
    main()