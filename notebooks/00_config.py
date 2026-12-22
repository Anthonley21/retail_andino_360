# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Configuración y utilidades comunes
# MAGIC
# MAGIC Todos los demás notebooks lo cargan con `%run ./00_config`. Aquí está **lo que puede cambiar
# MAGIC entre entornos** (catálogo, esquemas, rutas) y las funciones que se repiten en todo el pipeline,
# MAGIC para no copiar y pegar lógica entre capas.
# MAGIC
# MAGIC | Bloque | Contenido |
# MAGIC |---|---|
# MAGIC | Parámetros | Catálogo, esquemas, Volume, lotes y fuentes |
# MAGIC | Contratos | Columnas esperadas por fuente (todo como `STRING` en Bronze) |
# MAGIC | Utilidades | Parseo de fechas/números, hash de fila, aplicación de reglas, cuarentena, bitácora |

# COMMAND ----------

import os
import uuid
from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Parámetros del entorno
# MAGIC El taller usa su propio catálogo (`taller_etl_databricks`), creado a mano en *Catalog*, para no mezclarse con
# MAGIC otros proyectos del workspace. Unity Catalog guarda los nombres en minúsculas. Si tu entorno es distinto,
# MAGIC cambia solo estas variables.

# COMMAND ----------

CATALOGO = os.environ.get("RETAIL_CATALOGO", "taller_etl_databricks")
ESQ_BRONZE = "bronze"
ESQ_SILVER = "silver"
ESQ_GOLD = "gold"
ESQ_CONTROL = "control"
VOLUMEN = "taller_retail"

# Carpeta del Volume donde se subió el contenido del ZIP (conservando subcarpetas)
RUTA_BASE = os.environ.get("RETAIL_RUTA_BASE", f"/Volumes/{CATALOGO}/{ESQ_BRONZE}/{VOLUMEN}")

# En el harness de pruebas locales se pone RETAIL_LOCAL=1; en Databricks no existe
EN_DATABRICKS = os.environ.get("RETAIL_LOCAL") != "1"

# Tolerancia monetaria para conciliación Silver vs Gold (ver docs/01_arquitectura_y_contratos.md §6)
TOLERANCIA_MONTO = 0.01
FECHA_MIN_NEGOCIO = "2026-01-01"   # ninguna orden válida puede ser anterior a esta fecha
ESTADOS_ORDEN = ["PENDING", "DELIVERED", "CANCELLED"]
ESTADOS_PAGO = ["APPROVED", "DECLINED"]
ESTADOS_FACTURA = ["PAID", "PENDING", "REJECTED"]
MONEDAS = ["USD"]

spark.conf.set("spark.sql.session.timeZone", "UTC")


def tabla(esquema: str, nombre: str) -> str:
    """Nombre completo de tabla en Unity Catalog: catalogo.esquema.tabla"""
    return f"{CATALOGO}.{esquema}.{nombre}"

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Lotes y fuentes
# MAGIC * **lote_01**: carga inicial de todas las fuentes.
# MAGIC * **lote_02**: cambios de órdenes (CDC). Trae `last_updated_at`, que define qué versión de una orden prevalece.
# MAGIC
# MAGIC Las filas del lote_01 no tienen marca de tiempo; se les asigna `fecha_corte` del lote como
# MAGIC `event_ts`. Así un evento del lote_02 siempre es más reciente que la carga inicial.

# COMMAND ----------

LOTES = {
    "lote_01": {"fecha_corte": "2026-12-01 00:00:00"},
    "lote_02": {"fecha_corte": "2026-12-02 23:59:59"},
}

FUENTES = [
    # fuente,              lote,      formato,   ruta relativa en el Volume,                         separador
    ("ordenes",            "lote_01", "csv",     "entrada_csv/ordenes_lote_01.csv",                  ","),
    ("facturas_proveedor", "lote_01", "csv",     "entrada_csv/facturas_proveedor_puntoycoma.csv",    ";"),
    ("devoluciones",       "lote_01", "csv",     "entrada_csv/devoluciones.csv",                     ","),
    ("clientes",           "lote_01", "jsonl",   "entrada_json/clientes.jsonl",                      None),
    ("pagos",              "lote_01", "jsonl",   "entrada_json/pagos.jsonl",                         None),
    ("productos",          "lote_01", "parquet", "entrada_parquet/productos.parquet",                None),
    ("inventario",         "lote_01", "parquet", "entrada_parquet/inventario.parquet",               None),
    ("ordenes",            "lote_02", "jsonl",   "incremental/ordenes_cambios_lote_02.jsonl",        None),
]

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Contratos de entrada (Bronze)
# MAGIC Bronze guarda **todo como texto**: no se pierde ningún valor por un cast fallido.
# MAGIC Los tipos reales se aplican en Silver. Para JSON se declara el esquema esperado; los campos que
# MAGIC no estén en el contrato no se descartan: quedan en `_raw_record` y listados en `_unknown_fields`.
# MAGIC
# MAGIC El contrato de órdenes es la **versión 2**: acepta `last_updated_at` y `promotion_code`
# MAGIC (opcionales, aparecen en el lote_02). En el lote_01 esas columnas quedan nulas.

# COMMAND ----------

CONTRATO_ORDENES = [
    "order_id", "customer_id", "product_id", "order_date", "quantity", "unit_price",
    "currency", "status", "channel", "source_system", "last_updated_at", "promotion_code",
]

ESQUEMAS_JSON = {
    "ordenes": ", ".join(f"{c} STRING" for c in CONTRATO_ORDENES),
    "clientes": (
        "customer_id STRING, name STRING, "
        "contact STRUCT<email: STRING, phone: STRING>, "
        "address STRUCT<city: STRING, country: STRING>, "
        "signup_at STRING, segment STRING"
    ),
    "pagos": (
        "payment_id STRING, order_id STRING, event_time STRING, "
        "payment STRUCT<method: STRING, amount: STRING, currency: STRING>, "
        "gateway STRUCT<provider: STRING, response: STRING>"
    ),
}

# Mapeo de bodegas a ciudades (dato de negocio provisto por el grupo, ver supuestos en el informe)
BODEGAS = {"UIO": "Quito", "GYE": "Guayaquil", "CUE": "Cuenca"}

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Utilidades de limpieza
# MAGIC Se usan funciones `try_*` de Spark SQL para que un valor malo devuelva `NULL` en vez de
# MAGIC romper el job (en serverless el modo ANSI está activo y un `cast` normal lanzaría error).

# COMMAND ----------

def limpiar_texto(c: str):
    """trim + cadena vacía => NULL"""
    return F.when(F.trim(F.col(c)) == "", None).otherwise(F.trim(F.col(c)))


def parse_fecha(c: str):
    """Acepta los dos formatos encontrados en el perfilado: yyyy-MM-dd y dd/MM/yyyy.
    Se verificó que en dd/MM/yyyy el segundo bloque nunca supera 12, por lo que no hay ambigüedad mes/día."""
    return F.coalesce(
        F.expr(f"try_to_timestamp(trim({c}), 'yyyy-MM-dd')"),
        F.expr(f"try_to_timestamp(trim({c}), 'dd/MM/yyyy')"),
    ).cast("date")


def parse_timestamp(c: str):
    """ISO-8601 con 'Z' (ej. 2026-12-02T11:00:00Z)"""
    return F.expr(f"try_cast(trim({c}) AS TIMESTAMP)")


def parse_decimal(c: str, precision: str = "12,2"):
    """Normaliza coma decimal ('99,90' -> 99.90). Solo reemplaza la coma si no hay punto,
    para no confundir separador de miles. Texto no numérico ('sin_precio') -> NULL."""
    limpio = F.trim(F.col(c))
    normal = F.when(limpio.contains(".") | ~limpio.contains(","), limpio) \
              .otherwise(F.regexp_replace(limpio, ",", "."))
    return F.when(normal.rlike(r"^-?\d+(\.\d+)?$"), normal).cast(f"decimal({precision})")


def parse_entero(c: str):
    """Solo enteros escritos con dígitos ('dos' o '2.5' -> NULL)"""
    limpio = F.trim(F.col(c))
    return F.when(limpio.rlike(r"^-?\d+$"), limpio).cast("int")


def hash_fila(cols):
    """Huella de negocio de una fila. Sirve para detectar duplicados exactos y cambios reales en MERGE."""
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in cols]), 256)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Reglas de calidad como datos
# MAGIC Cada regla es un diccionario con `codigo`, `problema`, `accion`, `resultado` y `falla` (la condición
# MAGIC que marca la fila como inválida). Esto permite:
# MAGIC 1. aplicarlas todas de una vez y guardar **todos** los motivos de una fila (`motivos`) y el principal (`reason_code`);
# MAGIC 2. mostrar el catálogo de reglas en el propio notebook como documentación viva
# MAGIC    (problema identificado → acción → resultado esperado).
# MAGIC
# MAGIC El orden de la lista define la prioridad del `reason_code`.

# COMMAND ----------

def aplicar_reglas(df: DataFrame, reglas: list) -> DataFrame:
    """Agrega `motivos` (array con todos los códigos que fallan) y `reason_code` (el primero)."""
    marcas = [F.when(F.coalesce(r["falla"], F.lit(False)), F.lit(r["codigo"])) for r in reglas]
    return (df
            .withColumn("motivos", F.filter(F.array(*marcas), lambda x: x.isNotNull()))
            .withColumn("reason_code", F.element_at("motivos", 1)))


def catalogo_reglas(fuente: str, reglas: list) -> DataFrame:
    filas = [(fuente, i + 1, r["codigo"], r["problema"], r["accion"], r["resultado"]) for i, r in enumerate(reglas)]
    return spark.createDataFrame(filas, "fuente string, prioridad int, codigo string, problema string, accion string, resultado_esperado string")


def separar_duplicados(df: DataFrame, claves: list, orden: list, col_hash: str = "_row_hash"):
    """Dentro de un lote, conserva una fila por clave y marca el resto como duplicado.
    - DUP_EXACTO: misma huella que la fila conservada (copia física)
    - DUP_CLAVE_CONFLICTO: misma clave pero contenido distinto (se conserva la de mayor precedencia)
    `orden` debe ser determinista para que la reejecución elija siempre la misma fila."""
    w = Window.partitionBy(*claves).orderBy(*orden)
    marcado = (df
               .withColumn("_rn", F.row_number().over(w))
               .withColumn("_hash_ganador", F.first(col_hash).over(w)))
    unicos = marcado.where("_rn = 1").drop("_rn", "_hash_ganador")
    dups = (marcado.where("_rn > 1")
            .withColumn("reason_code", F.when(F.col(col_hash) == F.col("_hash_ganador"), "DUP_EXACTO")
                                        .otherwise("DUP_CLAVE_CONFLICTO"))
            .withColumn("motivos", F.array("reason_code"))
            .drop("_rn", "_hash_ganador"))
    return unicos, dups

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Escritura, cuarentena y bitácora
# MAGIC * **Cuarentena**: una sola tabla para todas las fuentes. Guarda el registro original completo
# MAGIC   (`registro_original` en JSON) para poder reprocesarlo. `categoria` separa `RECHAZADO` de `DUPLICADO`
# MAGIC   (categorías excluyentes, necesarias para la prueba de conciliación).
# MAGIC * La cuarentena se escribe con `replaceWhere` por `(fuente, batch_id)`: reprocesar un lote **reemplaza**
# MAGIC   su cuarentena en lugar de duplicarla (idempotencia).
# MAGIC * **ctl_cargas**: bitácora append-only de cada ejecución de Silver (conteos y resultado del MERGE).
# MAGIC   Nunca se borra: es la evidencia de las reejecuciones.

# COMMAND ----------

T_CUARENTENA = tabla(ESQ_SILVER, "cuarentena")
T_CTL_INGESTAS = tabla(ESQ_CONTROL, "ctl_ingestas")
T_CTL_CARGAS = tabla(ESQ_CONTROL, "ctl_cargas")
T_CTL_PRUEBAS = tabla(ESQ_CONTROL, "ctl_pruebas")

ESQUEMA_CTL_INGESTAS = ("run_id string, fuente string, batch_id string, formato string, ruta string, "
                        "filas long, estado string, detalle string, ingest_ts timestamp")
ESQUEMA_CTL_CARGAS = ("run_id string, capa string, fuente string, batch_id string, n_origen long, "
                      "n_aceptados long, n_rechazados long, n_duplicados long, n_insertados long, "
                      "n_actualizados long, n_sin_cambio long, n_ignorados_tardios long, "
                      "cuadra boolean, detalle string, carga_ts timestamp")


def nuevo_run_id() -> str:
    return uuid.uuid4().hex[:12]


def existe_tabla(nombre: str) -> bool:
    return spark.catalog.tableExists(nombre)


def escribir_tabla(df: DataFrame, nombre: str, modo: str = "overwrite", replace_where: str = None):
    """Punto único de escritura (Delta es el formato por defecto en Databricks).
    - overwrite: tablas Silver/Gold que se recalculan completas a partir de la capa anterior.
    - append: Bronze y bitácoras (histórico que no se toca).
    - replace_where: reemplaza solo una partición lógica (cuarentena de un lote)."""
    w = df.write.mode(modo)
    if modo == "overwrite" and replace_where is None:
        w = w.option("overwriteSchema", "true")
    if replace_where is not None and existe_tabla(nombre):
        w = w.option("replaceWhere", replace_where)
    if modo == "append":
        w = w.option("mergeSchema", "true")
    w.saveAsTable(nombre)


def merge_upsert(nombre: str, src: DataFrame, clave: str, condicion_update: str):
    """MERGE Delta genérico: inserta claves nuevas y actualiza solo cuando se cumple `condicion_update`
    (expresión SQL con alias s = origen, t = destino). Si la tabla no existe, la crea con `src`."""
    if not existe_tabla(nombre):
        escribir_tabla(src, nombre)
        return
    src.createOrReplaceTempView("_src_merge")
    spark.sql(f"""
        MERGE INTO {nombre} AS t
        USING _src_merge AS s
        ON t.{clave} = s.{clave}
        WHEN MATCHED AND ({condicion_update}) THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)


def a_cuarentena(df: DataFrame, fuente: str, batch_id: str, categoria: str,
                 col_clave: str, cols_originales: list) -> DataFrame:
    """Lleva cualquier DataFrame rechazado al formato estándar de cuarentena."""
    return df.select(
        F.lit(fuente).alias("fuente"),
        F.lit(batch_id).alias("batch_id"),
        F.lit(categoria).alias("categoria"),
        F.col("reason_code"),
        F.col("motivos"),
        F.col(col_clave).cast("string").alias("clave_registro"),
        F.to_json(F.struct(*[F.col(c) for c in cols_originales])).alias("registro_original"),
        F.col("_source_file"),
        F.col("_ingest_run_id"),
        F.current_timestamp().alias("cuarentena_ts"),
    )


def guardar_cuarentena(df_cuarentena: DataFrame, fuente: str, batch_id: str):
    escribir_tabla(df_cuarentena, T_CUARENTENA, modo="overwrite",
                   replace_where=f"fuente = '{fuente}' AND batch_id = '{batch_id}'")


def registrar_carga(run_id, capa, fuente, batch_id, n_origen, n_aceptados, n_rechazados, n_duplicados,
                    n_insertados=None, n_actualizados=None, n_sin_cambio=None, n_ignorados=None, detalle=""):
    cuadra = n_origen == n_aceptados + n_rechazados + n_duplicados
    fila = [(run_id, capa, fuente, batch_id, n_origen, n_aceptados, n_rechazados, n_duplicados,
             n_insertados, n_actualizados, n_sin_cambio, n_ignorados, cuadra, detalle)]
    esquema = ESQUEMA_CTL_CARGAS.replace(", carga_ts timestamp", "")
    df = spark.createDataFrame(fila, esquema).withColumn("carga_ts", F.current_timestamp())
    escribir_tabla(df, T_CTL_CARGAS, modo="append")
    estado = "OK" if cuadra else "NO CUADRA"
    print(f"[{fuente} · {batch_id}] origen={n_origen} = aceptados={n_aceptados} + rechazados={n_rechazados} "
          f"+ duplicados={n_duplicados} -> {estado}")
    if not cuadra:
        raise ValueError(f"Conciliación de conteos fallida para {fuente}/{batch_id}")


def bronze_ultimo_lote(nombre_bronze: str, batch_id: str = None) -> DataFrame:
    """Filas Bronze de un lote, tomando solo la última ingesta de ese lote.
    Si batch_id es None se usa el lote más reciente disponible para esa fuente."""
    df = spark.table(nombre_bronze)
    if batch_id is None:
        batch_id = df.agg(F.max("_batch_id")).first()[0]
    df = df.where(F.col("_batch_id") == batch_id)
    ultima = df.agg(F.max(F.struct("_ingest_ts", "_ingest_run_id")).alias("m")).first()["m"]["_ingest_run_id"]
    return df.where(F.col("_ingest_run_id") == ultima), batch_id


def obtener_widget(nombre: str, defecto: str) -> str:
    try:
        dbutils.widgets.text(nombre, defecto)
        return dbutils.widgets.get(nombre).strip() or defecto
    except Exception:
        return defecto

# COMMAND ----------

print(f"Config cargada · catálogo={CATALOGO} · ruta={RUTA_BASE}")
