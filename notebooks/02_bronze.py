# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Ingesta Bronze
# MAGIC
# MAGIC **Fase B.** Lee los archivos del lote indicado (CSV con `,` y `;`, JSONL anidado y Parquet) y los
# MAGIC guarda **sin limpiar**: el objetivo de Bronze es conservar la evidencia original.
# MAGIC
# MAGIC | Decisión | Por qué |
# MAGIC |---|---|
# MAGIC | CSV y JSON se leen como texto (`STRING`) | Un `cast` fallido en la lectura perdería el valor original (`'sin_precio'`, `'dos'`) |
# MAGIC | JSON se lee línea a línea y se guarda `_raw_record` | Si llega un campo nuevo no se pierde: queda en el JSON y en `_unknown_fields` |
# MAGIC | Se agregan `_source_file`, `_batch_id`, `_ingest_ts`, `_ingest_run_id` | Trazabilidad de cada fila hasta su archivo y ejecución |
# MAGIC | Escritura en modo `append` | Nunca se sobrescribe el histórico Bronze |
# MAGIC | Si un archivo ya se ingirió para ese lote, se omite | Repetir el lote no duplica Bronze; queda registrado como `OMITIDO` en `ctl_ingestas` |
# MAGIC
# MAGIC Parámetro `batch_id`: `lote_01` (carga inicial, 7 fuentes) o `lote_02` (cambios de órdenes).
# MAGIC `forzar_reingesta = si` vuelve a ingerir aunque ya exista (queda como nueva ingesta; Silver usa siempre la última).

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

BATCH_ID = obtener_widget("batch_id", "lote_01")
FORZAR = obtener_widget("forzar_reingesta", "no").lower() == "si"
RUN_ID = nuevo_run_id()

assert BATCH_ID in LOTES, f"batch_id desconocido: {BATCH_ID}"
fuentes_lote = [f for f in FUENTES if f[1] == BATCH_ID]
print(f"Ingesta Bronze · {BATCH_ID} · run_id={RUN_ID} · fuentes={[f[0] for f in fuentes_lote]}")

# COMMAND ----------

# MAGIC %md ## Lectores por formato

# COMMAND ----------

def leer_csv(ruta: str, sep: str) -> DataFrame:
    df = (spark.read
          .option("header", True)
          .option("sep", sep)
          .option("encoding", "UTF-8")
          .option("inferSchema", False)          # todo como STRING
          .csv(ruta)
          .withColumn("_source_file", F.col("_metadata.file_path")))
    originales = [c for c in df.columns if c != "_source_file"]
    return (df.withColumn("_raw_record", F.to_json(F.struct(*originales)))
              .withColumn("_unknown_fields", F.array().cast("array<string>")))


def leer_jsonl(ruta: str, fuente: str) -> DataFrame:
    esquema = ESQUEMAS_JSON[fuente]
    campos_contrato = spark.createDataFrame([], esquema).columns   # campos de primer nivel del contrato
    df = (spark.read.text(ruta)
          .withColumn("_source_file", F.col("_metadata.file_path"))
          .withColumn("_parsed", F.from_json("value", esquema))
          .withColumn("_claves", F.json_object_keys("value")))
    return df.select(
        "_parsed.*",
        F.col("value").alias("_raw_record"),
        F.array_except("_claves", F.array(*[F.lit(c) for c in campos_contrato])).alias("_unknown_fields"),
        "_source_file",
    )


def leer_parquet(ruta: str) -> DataFrame:
    df = spark.read.parquet(ruta).withColumn("_source_file", F.col("_metadata.file_path"))
    originales = [c for c in df.columns if c != "_source_file"]
    # Parquet ya trae tipos; se conservan y se guarda también la representación original
    return (df.withColumn("_raw_record", F.to_json(F.struct(*originales)))
              .withColumn("_unknown_fields", F.array().cast("array<string>")))

# COMMAND ----------

def alinear_ordenes(df: DataFrame) -> DataFrame:
    """CSV (lote_01) y JSONL (lote_02) van a la misma tabla bronze.ordenes con el contrato v2.
    Las columnas que un formato no trae quedan nulas."""
    for c in CONTRATO_ORDENES:
        if c not in df.columns:
            df = df.withColumn(c, F.lit(None).cast("string"))
    return df.select(*CONTRATO_ORDENES, "_raw_record", "_unknown_fields", "_source_file")


def ya_ingerido(fuente: str, ruta: str) -> bool:
    if not existe_tabla(T_CTL_INGESTAS):
        return False
    return (spark.table(T_CTL_INGESTAS)
            .where((F.col("fuente") == fuente) & (F.col("batch_id") == BATCH_ID) &
                   (F.col("ruta") == ruta) & (F.col("estado") == "OK"))
            .limit(1).count() > 0)


def log_ingesta(fuente, formato, ruta, filas, estado, detalle=""):
    fila = [(RUN_ID, fuente, BATCH_ID, formato, ruta, filas, estado, detalle)]
    esquema = ESQUEMA_CTL_INGESTAS.replace(", ingest_ts timestamp", "")
    escribir_tabla(spark.createDataFrame(fila, esquema).withColumn("ingest_ts", F.current_timestamp()),
                   T_CTL_INGESTAS, modo="append")

# COMMAND ----------

# MAGIC %md ## Ingesta

# COMMAND ----------

resumen = []
for fuente, _, formato, ruta_rel, sep in fuentes_lote:
    ruta = f"{RUTA_BASE}/{ruta_rel}"
    destino = tabla(ESQ_BRONZE, fuente)

    if ya_ingerido(fuente, ruta_rel) and not FORZAR:
        log_ingesta(fuente, formato, ruta_rel, 0, "OMITIDO", "archivo ya ingerido para este lote")
        resumen.append((fuente, formato, 0, "OMITIDO"))
        continue

    if formato == "csv":
        df = leer_csv(ruta, sep)
    elif formato == "jsonl":
        df = leer_jsonl(ruta, fuente)
    else:
        df = leer_parquet(ruta)

    if fuente == "ordenes":
        df = alinear_ordenes(df)

    df = (df.withColumn("_batch_id", F.lit(BATCH_ID))
            .withColumn("_ingest_run_id", F.lit(RUN_ID))
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_bronze_id", F.concat_ws("-", F.lit(RUN_ID), F.monotonically_increasing_id().cast("string"))))

    filas = df.count()
    escribir_tabla(df, destino, modo="append")
    con_campos_extra = df.where(F.size("_unknown_fields") > 0).count()
    detalle = f"{con_campos_extra} filas con campos fuera de contrato" if con_campos_extra else ""
    log_ingesta(fuente, formato, ruta_rel, filas, "OK", detalle)
    resumen.append((fuente, formato, filas, "OK" + (f" ({detalle})" if detalle else "")))

display(spark.createDataFrame(resumen, "fuente string, formato string, filas long, estado string"))

# COMMAND ----------

# MAGIC %md ## Evidencia: conteos por archivo y lote en Bronze

# COMMAND ----------

conteos = None
for fuente in sorted({f[0] for f in FUENTES}):
    t = tabla(ESQ_BRONZE, fuente)
    if existe_tabla(t):
        c = (spark.table(t).groupBy("_batch_id", "_source_file", "_ingest_run_id")
             .agg(F.count("*").alias("filas"), F.min("_ingest_ts").alias("ingest_ts"))
             .withColumn("tabla_bronze", F.lit(t)))
        conteos = c if conteos is None else conteos.unionByName(c)
display(conteos.orderBy("tabla_bronze", "_batch_id", "ingest_ts"))
