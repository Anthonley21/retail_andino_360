# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Silver: órdenes (validación + carga incremental con MERGE)
# MAGIC
# MAGIC **Fases C y D.** Procesa las órdenes de **un lote** y las integra a `silver.ordenes` con `MERGE`.
# MAGIC Se ejecuta tres veces en la demostración: `lote_01`, `lote_02` y otra vez `lote_02`.
# MAGIC
# MAGIC ### Política de identidad y precedencia
# MAGIC * **Clave del pedido:** `order_id` (una orden = una línea con un producto; así viene en el origen).
# MAGIC * **Qué versión prevalece:** la de mayor `event_ts`. En el lote_02 es `last_updated_at`; en el lote_01,
# MAGIC   que no trae marca de tiempo, es la `fecha_corte` del lote (`2026-12-01 00:00`).
# MAGIC * **Actualización tardía:** si llega un evento con `event_ts` menor o igual al guardado y contenido distinto,
# MAGIC   **no se aplica** y se cuenta como `ignorado_tardio` en la bitácora. Así, reprocesar el lote_01 después
# MAGIC   del lote_02 no “retrocede” los estados.
# MAGIC * **Idempotencia:** el `MERGE` solo actualiza si el evento es más nuevo **y** su huella (`_row_hash`)
# MAGIC   cambió. Repetir un lote ya aplicado da 0 inserciones y 0 actualizaciones.
# MAGIC
# MAGIC ### Esquema variable (lote_02)
# MAGIC * `last_updated_at` y `promotion_code` son columnas nuevas **previstas** en el contrato v2 → se cargan.
# MAGIC * Campos **no previstos** (`unknown_field`) no se convierten en columnas: quedan en `_raw_record` y
# MAGIC   `_unknown_fields` en Bronze, y se informan en la bitácora. Ningún campo se pierde en silencio.
# MAGIC * Filas a las que les faltan campos obligatorios → cuarentena `ORD_CAMPOS_FALTANTES`.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

BATCH_ID = obtener_widget("batch_id", "lote_01")
RUN_ID = nuevo_run_id()
T_SILVER_ORD = tabla(ESQ_SILVER, "ordenes")
assert BATCH_ID in LOTES, f"batch_id desconocido: {BATCH_ID}"
FECHA_CORTE = LOTES[BATCH_ID]["fecha_corte"]
print(f"Silver órdenes · {BATCH_ID} · run_id={RUN_ID}")

# COMMAND ----------

# MAGIC %md ## 1. Lectura del lote y normalización

# COMMAND ----------

bz, _ = bronze_ultimo_lote(tabla(ESQ_BRONZE, "ordenes"), BATCH_ID)
n_origen = bz.count()
n_campos_extra = bz.where(F.size("_unknown_fields") > 0).count()

clientes_ok = spark.table(tabla(ESQ_SILVER, "clientes")).select(F.col("customer_id").alias("_cli_ok"))
productos_ok = spark.table(tabla(ESQ_SILVER, "productos")).select(F.col("product_id").alias("_prod_ok"))

ord_norm = (bz
    .withColumn("n_order_id", F.upper(limpiar_texto("order_id")))
    .withColumn("n_customer_id", F.upper(limpiar_texto("customer_id")))
    .withColumn("n_product_id", F.upper(limpiar_texto("product_id")))
    .withColumn("n_order_date", parse_fecha("order_date"))
    .withColumn("n_quantity", parse_entero("quantity"))
    .withColumn("n_unit_price", parse_decimal("unit_price"))
    .withColumn("n_currency", F.upper(limpiar_texto("currency")))
    .withColumn("n_status", F.upper(limpiar_texto("status")))
    .withColumn("n_channel", F.upper(limpiar_texto("channel")))
    .withColumn("n_source_system", F.upper(limpiar_texto("source_system")))
    .withColumn("n_promotion_code", F.upper(limpiar_texto("promotion_code")))
    .withColumn("n_event_ts", F.coalesce(parse_timestamp("last_updated_at"), F.lit(FECHA_CORTE).cast("timestamp")))
    .join(clientes_ok, F.col("n_customer_id") == F.col("_cli_ok"), "left")
    .join(productos_ok, F.col("n_product_id") == F.col("_prod_ok"), "left"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Reglas de calidad
# MAGIC Se distingue **validez sintáctica** (¿el valor se puede leer?) de **validez de negocio** (¿tiene sentido?).
# MAGIC Ejemplo: `-2` es una cantidad sintácticamente válida, pero en el archivo de órdenes no hay forma de saber
# MAGIC a qué venta original devolvería; las devoluciones llegan por su propio archivo. Por eso va a cuarentena
# MAGIC para revisión y no se interpreta como devolución.

# COMMAND ----------

OBLIGATORIOS = ["n_order_id", "n_customer_id", "n_product_id", "order_date", "quantity", "unit_price", "n_status"]

REGLAS_ORDENES = [
    {"codigo": "ORD_CAMPOS_FALTANTES",
     "problema": "Faltan campos obligatorios (típico de un cambio de esquema en el lote_02)",
     "accion": "Cuarentena; el JSON original queda en registro_original",
     "resultado": "Solo órdenes completas llegan a Silver",
     "falla": reduce(lambda a, b: a | b, [F.col(c).isNull() for c in OBLIGATORIOS])},
    {"codigo": "ORD_FECHA_INVALIDA", "problema": "order_date no reconocible (ej. 'fecha_desconocida')",
     "accion": "Se aceptan yyyy-MM-dd y dd/MM/yyyy; lo demás a cuarentena",
     "resultado": "order_date siempre de tipo DATE",
     "falla": F.col("order_date").isNotNull() & F.col("n_order_date").isNull()},
    {"codigo": "ORD_FECHA_FUERA_RANGO", "problema": "Fecha anterior al inicio de operación o posterior al corte del lote",
     "accion": "Cuarentena", "resultado": "Sin ventas futuras ni fechas absurdas",
     "falla": (F.col("n_order_date") < F.lit(FECHA_MIN_NEGOCIO).cast("date")) |
              (F.col("n_order_date") > F.lit(FECHA_CORTE).cast("date"))},
    {"codigo": "ORD_CANTIDAD_INVALIDA", "problema": "Cantidad no numérica (ej. 'dos')",
     "accion": "Cuarentena (no se intenta traducir texto a número)", "resultado": "quantity entera",
     "falla": F.col("quantity").isNotNull() & F.col("n_quantity").isNull()},
    {"codigo": "ORD_CANTIDAD_NEGATIVA", "problema": "Cantidad negativa; podría ser devolución pero no referencia la venta original",
     "accion": "Cuarentena para revisión", "resultado": "Las devoluciones solo entran por devoluciones.csv",
     "falla": F.col("n_quantity") < 0},
    {"codigo": "ORD_CANTIDAD_CERO", "problema": "Cantidad 0: no hay venta que registrar",
     "accion": "Cuarentena", "resultado": "Toda orden en Silver mueve al menos 1 unidad",
     "falla": F.col("n_quantity") == 0},
    {"codigo": "ORD_PRECIO_INVALIDO", "problema": "Precio no numérico (ej. 'sin_precio')",
     "accion": "Coma decimal se normaliza; texto va a cuarentena (no se imputa precio de catálogo)",
     "resultado": "unit_price DECIMAL(12,2)",
     "falla": F.col("unit_price").isNotNull() & F.col("n_unit_price").isNull()},
    {"codigo": "ORD_PRECIO_NO_POSITIVO", "problema": "Precio <= 0", "accion": "Cuarentena",
     "resultado": "Importes positivos", "falla": F.col("n_unit_price") <= 0},
    {"codigo": "ORD_ESTADO_INVALIDO", "problema": "Estado fuera de PENDING/DELIVERED/CANCELLED tras normalizar ' delivered '",
     "accion": "trim + upper; lo que no calce va a cuarentena", "resultado": "3 estados canónicos",
     "falla": F.col("n_status").isNotNull() & ~F.col("n_status").isin(ESTADOS_ORDEN)},
    {"codigo": "ORD_MONEDA_NO_SOPORTADA", "problema": "Moneda nula o distinta de USD",
     "accion": "Cuarentena (no hay tabla de tipo de cambio)", "resultado": "Todos los importes en USD",
     "falla": F.col("n_currency").isNull() | ~F.col("n_currency").isin(MONEDAS)},
    {"codigo": "ORD_CLIENTE_HUERFANO", "problema": "customer_id no existe en silver.clientes (ej. C99999)",
     "accion": "Cuarentena; se reprocesa si el cliente llega después", "resultado": "Integridad referencial con clientes",
     "falla": F.col("n_customer_id").isNotNull() & F.col("_cli_ok").isNull()},
    {"codigo": "ORD_PRODUCTO_HUERFANO", "problema": "product_id no existe en silver.productos (ej. P9999)",
     "accion": "Cuarentena", "resultado": "Integridad referencial con productos",
     "falla": F.col("n_product_id").isNotNull() & F.col("_prod_ok").isNull()},
]
display(catalogo_reglas("ordenes", REGLAS_ORDENES))

# COMMAND ----------

# MAGIC %md ## 3. Aceptados, rechazados y duplicados dentro del lote

# COMMAND ----------

COLS_NEGOCIO = ["n_order_id", "n_customer_id", "n_product_id", "n_order_date", "n_quantity", "n_unit_price",
                "n_currency", "n_status", "n_channel", "n_source_system", "n_promotion_code"]

ord_eval = aplicar_reglas(ord_norm.withColumn("_row_hash", hash_fila(COLS_NEGOCIO)), REGLAS_ORDENES)
rechazados = ord_eval.where(F.size("motivos") > 0)
# Precedencia dentro del lote: evento más reciente; desempate determinista por huella y id Bronze
aceptados, duplicados = separar_duplicados(
    ord_eval.where(F.size("motivos") == 0), ["n_order_id"],
    [F.col("n_event_ts").desc(), F.col("_row_hash"), F.col("_bronze_id")])

fuente_merge = aceptados.select(
    F.col("n_order_id").alias("order_id"), F.col("n_customer_id").alias("customer_id"),
    F.col("n_product_id").alias("product_id"), F.col("n_order_date").alias("order_date"),
    F.col("n_quantity").alias("quantity"), F.col("n_unit_price").alias("unit_price"),
    (F.col("n_quantity") * F.col("n_unit_price")).cast("decimal(14,2)").alias("monto_linea"),
    F.col("n_currency").alias("currency"), F.col("n_status").alias("status"),
    F.col("n_channel").alias("channel"), F.col("n_source_system").alias("source_system"),
    F.col("n_promotion_code").alias("promotion_code"), F.col("n_event_ts").alias("event_ts"),
    "_row_hash", "_batch_id", "_source_file", "_ingest_ts", "_bronze_id",
    F.current_timestamp().alias("_silver_ts"))

n_acept, n_rech, n_dup = aceptados.count(), rechazados.count(), duplicados.count()
display(rechazados.groupBy("reason_code").count().orderBy(F.desc("count")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. MERGE incremental
# MAGIC Antes del `MERGE` se clasifica cada fila contra el estado actual. Esto da conteos explícitos
# MAGIC (no depende de las métricas internas de Delta) y documenta el **estado antes/después**.

# COMMAND ----------

def clasificar_contra_destino(src: DataFrame) -> DataFrame:
    if not existe_tabla(T_SILVER_ORD):
        return src.withColumn("accion_merge", F.lit("INSERTAR"))
    tgt = spark.table(T_SILVER_ORD).select("order_id", F.col("event_ts").alias("t_ts"), F.col("_row_hash").alias("t_hash"))
    return (src.join(tgt, "order_id", "left")
            .withColumn("accion_merge",
                F.when(F.col("t_ts").isNull(), "INSERTAR")
                 .when(F.col("_row_hash") == F.col("t_hash"), "SIN_CAMBIO")
                 .when(F.col("event_ts") > F.col("t_ts"), "ACTUALIZAR")
                 .otherwise("IGNORADO_TARDIO"))
            .drop("t_ts", "t_hash"))


# Regla de precedencia del MERGE: solo se actualiza si el evento es más nuevo Y el contenido cambió
CONDICION_UPDATE = "s.event_ts > t.event_ts AND s._row_hash <> t._row_hash"

# La clasificación se materializa ANTES del MERGE (después del MERGE el destino ya cambió).
# Se usa collect() porque serverless no admite .cache(); son pocas filas.
clasif = clasificar_contra_destino(fuente_merge)
conteo_acciones = {r["accion_merge"]: r["count"] for r in clasif.groupBy("accion_merge").count().collect()}
df_ejemplos = (clasif.where("accion_merge IN ('ACTUALIZAR','IGNORADO_TARDIO')")
               .select("order_id", "status", "promotion_code", "event_ts", "accion_merge").limit(20))
ejemplos = df_ejemplos.collect()
filas_antes = spark.table(T_SILVER_ORD).count() if existe_tabla(T_SILVER_ORD) else 0

merge_upsert(T_SILVER_ORD, fuente_merge, "order_id", CONDICION_UPDATE)

filas_despues = spark.table(T_SILVER_ORD).count()
print(f"Estado antes: {filas_antes} órdenes · después: {filas_despues} órdenes")
print("Acciones:", conteo_acciones)
if ejemplos:
    display(spark.createDataFrame(ejemplos, df_ejemplos.schema))

# COMMAND ----------

# MAGIC %md ## 5. Cuarentena y conciliación del lote

# COMMAND ----------

ORIG_ORD = CONTRATO_ORDENES + ["_unknown_fields"]
cuarentena = (a_cuarentena(rechazados, "ordenes", BATCH_ID, "RECHAZADO", "order_id", ORIG_ORD)
              .unionByName(a_cuarentena(duplicados, "ordenes", BATCH_ID, "DUPLICADO", "order_id", ORIG_ORD)))
guardar_cuarentena(cuarentena, "ordenes", BATCH_ID)

registrar_carga(
    RUN_ID, "silver", "ordenes", BATCH_ID, n_origen, n_acept, n_rech, n_dup,
    n_insertados=conteo_acciones.get("INSERTAR", 0), n_actualizados=conteo_acciones.get("ACTUALIZAR", 0),
    n_sin_cambio=conteo_acciones.get("SIN_CAMBIO", 0), n_ignorados=conteo_acciones.get("IGNORADO_TARDIO", 0),
    detalle=f"antes={filas_antes}; despues={filas_despues}; filas_con_campos_fuera_de_contrato={n_campos_extra}")

assert filas_despues - filas_antes == conteo_acciones.get("INSERTAR", 0), "El MERGE insertó un número inesperado de filas"

# COMMAND ----------

# MAGIC %md ## 6. Historial de cargas de órdenes (evidencia de idempotencia)

# COMMAND ----------

display(spark.table(T_CTL_CARGAS).where("fuente = 'ordenes'").orderBy("carga_ts"))
