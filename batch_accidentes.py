# ================================
# CONFIGURACIÓN INICIAL
# ================================
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, year, month, to_timestamp

# Crear sesión de Spark
spark = SparkSession.builder \
    .appName("Accidentes Colombia") \
    .getOrCreate()

# Quitar logs innecesarios
spark.sparkContext.setLogLevel("ERROR")

# ================================
# CARGAR DATASET
# ================================
ruta = "C:/Users/Nameless/Documents/UNAD/big data/accidentes/accidentes.csv"

df = spark.read.csv(ruta, header=True, inferSchema=True)

print("=== DATOS INICIALES ===")
df.show(5)

# ================================
# LIMPIEZA DE DATOS
# ================================
df = df.dropna()

# ================================
# CORRECCIÓN DE FECHA
# ================================
df = df.withColumn(
    "Fecha_Accidente",
    to_timestamp(col("Fecha_Accidente"), "yyyy MMM dd hh:mm:ss a")
)

# Eliminar filas donde la fecha no se pudo convertir
df = df.dropna(subset=["Fecha_Accidente"])

# ================================
# CREAR COLUMNAS DE TIEMPO
# ================================
df = df.withColumn("anio", year(col("Fecha_Accidente")))
df = df.withColumn("mes", month(col("Fecha_Accidente")))

# ================================
# ANÁLISIS 1: ACCIDENTES POR AÑO
# ================================
print("=== ACCIDENTES POR AÑO ===")

df.groupBy("anio") \
  .count() \
  .withColumnRenamed("count", "total") \
  .orderBy("anio") \
  .show()

# ================================
# ANÁLISIS 2: ACCIDENTES POR MES
# ================================
print("=== ACCIDENTES POR MES ===")

df.groupBy("mes") \
  .count() \
  .withColumnRenamed("count", "total") \
  .orderBy("mes") \
  .show()

# ================================
# ANÁLISIS 3: GRAVEDAD
# ================================
print("=== ACCIDENTES POR GRAVEDAD ===")

df.groupBy("GRAVEDAD_ACCIDENTE") \
  .count() \
  .withColumnRenamed("count", "total") \
  .orderBy(col("total").desc()) \
  .show()

# ================================
# ANÁLISIS 4: TIPO
# ================================
print("=== ACCIDENTES POR TIPO ===")

df.groupBy("CLASE_ACCIDENTE") \
  .count() \
  .withColumnRenamed("count", "total") \
  .orderBy(col("total").desc()) \
  .show()

# ================================
# ANÁLISIS 5: SEXO
# ================================
print("=== ACCIDENTES POR SEXO ===")

df.groupBy("SEXO_VICTIMA") \
  .count() \
  .withColumnRenamed("count", "total") \
  .show()

# ================================
# ANÁLISIS 6: PROMEDIO EDAD
# ================================
print("=== PROMEDIO DE EDAD ===")

df.selectExpr("avg(EDAD_VICTIMA) as promedio_edad").show()

# ================================
# FINALIZAR
# ================================
spark.stop()