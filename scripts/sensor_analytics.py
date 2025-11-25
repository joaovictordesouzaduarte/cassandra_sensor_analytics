from pyspark.sql import SparkSession
from datetime import datetime
from pyspark.sql.functions import max as spark_max, min as spark_min, desc, corr
def get_spark_session():
    spark_session =SparkSession.builder \
        .appName("SensorAnalytics") \
        .config("spark.jars.packages", "com.datastax.spark:spark-cassandra-connector_2.12:3.5.1") \
        .config("spark.sql.extensions", "com.datastax.spark.connector.CassandraSparkExtensions") \
        .config("spark.cassandra.connection.host", "cassandra") \
        .config("spark.cassandra.connection.port", "9042") \
        .getOrCreate()

    print('Spark session created')
    return spark_session

#Qual sensor apresentou a maior variação de temperatura em um dia específico?
def get_max_variation_temperature_by_day(spark: SparkSession, date: str):
    df = spark.read.format("org.apache.spark.sql.cassandra") \
        .options(table="sensor_data", keyspace="sensor_analytics") \
        .load()
    
    # Se date for uma string, converter para datetime
    if isinstance(date, str):
        date = datetime.strptime(date, "%Y-%m-%d")

    df = df.filter(df['date'] == date)
    df = df.groupBy('sensor_id') \
        .agg((spark_max('max_temperatura') - spark_min('min_temperatura')) / spark_min('min_temperatura')) \
        .alias('variacao_temperatura')
    df.show()
    return df
def get_correlation_between_temperature_and_humidity(df_spark):

    df_spark = df_spark.groupBy('sensor_id') \
        .agg(corr('max_temperatura', 'max_umidade')) \
        .alias('correlacao_temperatura_umidade')
    df_spark.show()
    return df_spark

def main():
    spark_session = get_spark_session()
    df = spark_session.read.format("org.apache.spark.sql.cassandra") \
        .options(table="sensor_data", keyspace="sensor_analytics") \
        .load()
    # get_max_variation_temperature_by_day(df, "2025-11-22")
    get_correlation_between_temperature_and_humidity(df)
if __name__ == "__main__":
    main()