from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StringType, DoubleType
import h3

def main():
    # 0. Khởi tạo SparkSession với cấu hình tối ưu bộ nhớ
    spark = SparkSession.builder.appName("Init_Dim_H3") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .config("spark.memory.offHeap.enabled", "true") \
        .config("spark.memory.offHeap.size", "2g") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "admin") \
        .config("spark.hadoop.fs.s3a.secret.key", "password123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
        .getOrCreate()

    # 1. Định nghĩa GeoJSON bao quanh biên giới Việt Nam 
    vn_polygon = {
        "type": "Polygon",
        "coordinates": [[
            [102.1, 23.4], [109.5, 23.4], [109.5, 8.3], [102.1, 8.3], [102.1, 23.4]
        ]]
    }

    # 2. Sử dụng h3.polyfill để lấy tất cả các ô H3 (res 9) nằm trong polygon
    h3_indices = list(h3.polyfill(vn_polygon, 9, geo_json_conformant=True))
    
    print(f"🚀 Đang sinh {len(h3_indices)} ô lục giác H3 phủ toàn bộ VN...")

    # 3. Tạo DataFrame bằng cách Parallelize để tránh OOM
    # Chia 11 triệu records thành 200 partitions để Spark phân tán công việc
    rdd = spark.sparkContext.parallelize(h3_indices, numSlices=200)
    df = rdd.map(lambda h: (h,)).toDF(["h3_index"])

    # 4. UDF lấy tâm lục giác (Dùng API v3)
    @F.udf(returnType=StringType())
    def get_lat(h3_index):
        lat, lon = h3.h3_to_geo(h3_index) 
        return str(lat)

    @F.udf(returnType=StringType())
    def get_lon(h3_index):
        lat, lon = h3.h3_to_geo(h3_index) 
        return str(lon)

    df_dim = df.withColumn("h3_center_lat", get_lat(F.col("h3_index")).cast(DoubleType())) \
               .withColumn("h3_center_lon", get_lon(F.col("h3_index")).cast(DoubleType()))
    
    # 5. Ghi vào Gold
    output_path = "s3a://gold/dim_h3/"
    
    # Gom lại thành 50 files/partitions trước khi lưu để tối ưu tốc độ ghi và tránh file quá nhỏ
    df_dim.repartition(50).write.format("delta").mode("overwrite").save(output_path)
    
    print("✅ Đã hoàn tất phủ H3 cho toàn bộ lãnh thổ Việt Nam!")

if __name__ == "__main__":
    main()