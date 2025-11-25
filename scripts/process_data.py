import argparse
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, avg, min as spark_min, max as spark_max, 
    count, hour, to_timestamp, from_unixtime
)
from pyspark.sql.types import TimestampType
import sys
import logging

logger = logging.getLogger(__name__)
logger.setLevel(logging.INFO) 

def create_spark_session(
    minio_endpoint: str = "http://minio:9000",
    minio_access_key: str = "minioadmin",
    minio_secret_key: str = "minioadmin",
    cassandra_host: str = "cassandra",
    cassandra_port: str = "9042"
) -> SparkSession:
    """
    Cria uma sessão Spark configurada para MinIO e Cassandra.
    
    Args:
        minio_endpoint: URL do endpoint MinIO
        minio_access_key: Chave de acesso MinIO
        minio_secret_key: Chave secreta MinIO
        cassandra_host: Host do Cassandra
        cassandra_port: Porta do Cassandra
    
    Returns:
        SparkSession configurada
    """
    spark = SparkSession.builder \
        .appName("ProcessMinIOToCassandra") \
        .config("spark.jars.packages", "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1") \
        .config("spark.executor.memory", "4g") \
        .config("spark.driver.memory", "2g") \
        .config("spark.executor.cores", "4") \
        .config("spark.executor.instances", "2") \
        .config("spark.sql.shuffle.partitions", "200") \
        .config("spark.default.parallelism", "200") \
        .config("spark.hadoop.fs.s3a.endpoint", minio_endpoint) \
        .config("spark.hadoop.fs.s3a.access.key", minio_access_key) \
        .config("spark.hadoop.fs.s3a.secret.key", minio_secret_key) \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false") \
        .config("spark.hadoop.fs.s3a.connection.timeout", "10000") \
        .config("spark.hadoop.fs.s3a.connection.maximum", "15") \
        .config("spark.hadoop.fs.s3a.retry.interval", "1000") \
        .config("spark.hadoop.fs.s3a.retry.limit", "3") \
        .config("spark.hadoop.fs.s3a.fast.upload", "true") \
        .config("spark.hadoop.fs.s3a.multipart.size", "67108864") \
        .config("spark.cassandra.connection.host", cassandra_host) \
        .config("spark.cassandra.connection.port", cassandra_port) \
        .config("spark.sql.extensions", "com.datastax.spark.connector.CassandraSparkExtensions") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.network.timeout", "800s") \
        .config("spark.executor.heartbeatInterval", "60s") \
        .getOrCreate()
    
    print("Spark session created")
    spark.sparkContext.setLogLevel("WARN")
    
    return spark
def read_data_from_minio(
    spark: SparkSession,
    bucket_name: str = "sensores",
    minio_endpoint: str = "http://minio:9000",
    file_format: str = "txt"
):
    """
    Lê arquivos do MinIO (suporta Parquet, CSV, TXT).
    
    Args:
        spark: SparkSession
        bucket_name: Nome do bucket
        minio_endpoint: URL do endpoint MinIO
        file_format: Formato do arquivo (parquet, csv, txt)
    
    Returns:
        DataFrame com os dados
    """
    # Ler todos os arquivos do bucket recursivamente
    s3a_path = f"s3a://{bucket_name}"
    print(f"\n{'='*60}")
    print("Lendo dados do MinIO...")
    print(f"Bucket: {bucket_name}")
    print(f"Path: {s3a_path}")
    print(f"Formato esperado: {file_format}")
    print(f"{'='*60}\n")
    
    try:
        if file_format == "parquet":
            # Ler arquivos Parquet
            df = spark.read.parquet(s3a_path)
        elif file_format in ["txt", "csv"]:
            # Ler arquivos TXT/CSV (separador tabular para TXT, vírgula para CSV)
            sep = "\t" if file_format == "txt" else ","
            df = spark.read \
                .option("header", "true") \
                .option("inferSchema", "true") \
                .option("delimiter", sep) \
                .csv(s3a_path + "/sensor_*/2025-*/part*.txt")
        else:
            raise ValueError(f"Formato não suportado: {file_format}")
        
        total_count = df.count()
        print(f"✓ Total de registros lidos: {total_count:,}")
        
        if total_count == 0:
            raise ValueError("Nenhum dado encontrado no bucket!")
        
        print("\nSchema dos dados:")
        df.printSchema()
        
        print("\nPrimeiras 5 linhas:")
        df.show(5, truncate=False)
        
        return df
        
    except Exception as e:
        logger.error(f"✗ Erro ao ler dados do MinIO: {e}")
        import traceback
        traceback.print_exc()
        raise

def aggregate_data(df):
    """
    Realiza agregações nos dados.
    
    Args:
        df: DataFrame com os dados brutos
    
    Returns:
        DataFrame agregado
    """
    print(f"\n{'='*60}")
    print("Realizando agregações...")
    print(f"{'='*60}\n")
    
    # Garantir que timestamp está no formato correto
    if "timestamp" in df.columns:
        # Se timestamp for string, converter para timestamp
        if df.schema["timestamp"].dataType != TimestampType():
            df = df.withColumn("timestamp", to_timestamp(col("timestamp")))
    
    # Agregações por sensor e hora
    print("Agregando por sensor_id e hora...")
    
    aggregated = df.groupBy(
        col("sensor_id"),
        hour(col("timestamp")).alias("hour"),
        col("timestamp").cast("date").alias("date")
    ).agg(
        avg("temperatura").alias("avg_temperatura"),
        spark_min("temperatura").alias("min_temperatura"),
        spark_max("temperatura").alias("max_temperatura"),
        avg("umidade").alias("avg_umidade"),
        spark_min("umidade").alias("min_umidade"),
        spark_max("umidade").alias("max_umidade"),
        avg("pressao").alias("avg_pressao"),
        spark_min("pressao").alias("min_pressao"),
        spark_max("pressao").alias("max_pressao"),
        count("*").alias("record_count")
    ).orderBy("sensor_id", "date", "hour")
    
    print(f"✓ Agregações concluídas")
    print(f"  Registros agregados: {aggregated.count():,}")
    
    print("\nAmostra dos dados agregados:")
    aggregated.show(10, truncate=False)
    
    return aggregated
def save_data_to_cassandra(aggregated):
    """
    Salva os dados agregados no Cassandra.
    
    Args:
        aggregated: DataFrame com os dados agregados
    """
    print(f"\n{'='*60}")
    print("Salvando dados no Cassandra...")
    print(f"{'='*60}\n")
    
    # Salvar os dados no Cassandra
    aggregated.write.format("org.apache.spark.sql.cassandra") \
        .options(table="sensor_data", keyspace="sensor_analytics") \
        .mode("append") \
        .save()
    print(f" Dados salvos no Cassandra")
    print(f"  Registros salvos: {aggregated.count():,}")
    print(f"{'='*60}\n")
    
    return aggregated
def execute():
    
    # Determinar formato do arquivo (padrão: txt)
    file_format = sys.argv[1] if len(sys.argv) > 1 else "txt"
    
    spark = create_spark_session()
    df = read_data_from_minio(spark, file_format=file_format)
    aggregated = aggregate_data(df)    
    save_data_to_cassandra(aggregated)
if __name__ == "__main__":
    execute()