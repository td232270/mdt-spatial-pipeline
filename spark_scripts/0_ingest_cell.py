import argparse
from pyspark.sql import SparkSession
import pyspark.sql.functions as F

def main():
    # 1. Khởi tạo Spark Session chuẩn Lakehouse
    spark = SparkSession.builder \
        .appName("Init_Dim_Cell_From_LandingZone") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "admin") \
        .config("spark.hadoop.fs.s3a.secret.key", "password123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

    print("🚀 Đang kéo file cấu hình trạm từ MinIO Landing Zone...")

    # 2. Định nghĩa đường dẫn
    # Tên file bác up lên MinIO phải khớp với tên này nhé (hoặc bác sửa lại cho đúng)
    input_csv = "s3a://landingzone/cell_conf_5g_nsa_hadong.csv" 
    output_delta = "s3a://gold/dim_cell/"

    try:
        # 3. Đọc CSV với header
        df_cell = spark.read.csv(input_csv, header=True, inferSchema=True)
        # (Lưu ý: Nhìn data bác dán có vẻ cách nhau bằng phím Tab. Nếu là dấu phẩy thì bác xóa param sep="\t" đi nhé)

        # 4. Trích xuất đúng các cột cần thiết và Ép kiểu (Cast) chuẩn xác
        df_clean = df_cell.select(
            F.col("cell_code").cast("string"),
            F.col("station_lat").cast("double"),
            F.col("station_lng").cast("double"),
            F.col("bandwidth").cast("double"),
            F.col("sector_id").cast("string"),
            F.col("sector_code").cast("string")
        )
        
        # 5. Khử trùng lặp (Dedup) theo cell_code để đảm bảo tính duy nhất cho Dimension
        df_final = df_clean.dropDuplicates(["cell_code"])

        # 6. Ghi đè xuống Delta Lake tầng Gold
        print("💾 Đang ghi đè dữ liệu Trạm (dim_cell) xuống Delta Lake (Gold)...")
        df_final.write.format("delta").mode("overwrite").save(output_delta)
        
        print(f"✅ Đã nạp thành công {df_final.count()} trạm vào Lakehouse tại s3a://gold/dim_cell/")
        
    except Exception as e:
        print(f"❌ Lỗi nạp dim_cell: {e}")

    spark.stop()

if __name__ == "__main__":
    main()