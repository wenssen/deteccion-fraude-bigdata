from pyspark.sql import SparkSession

spark = (
    SparkSession.builder.appName("PruebaHDFS").getOrCreate()
)

print("=== Leyendo archivo desde HDFS ===")

#df = spark.read.text("/datos/entrada/hola.txt") # por la configuracion de docker
df = spark.read.text("hdfs://namenode:9000/datos/entrada/hola.txt")

df.show(truncate=False)


print("=== Contando registros ===")

print("Cantidad:", df.count())


spark.stop()