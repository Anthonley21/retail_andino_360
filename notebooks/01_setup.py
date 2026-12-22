# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Setup del Lakehouse
# MAGIC
# MAGIC **Fase A (infraestructura).** Deja el entorno listo sin pasos manuales:
# MAGIC 1. Crea el catálogo, los esquemas y el Volume (si no existen).
# MAGIC 2. Si faltan los archivos de origen en el Volume, los **copia desde la carpeta `datos/` del repositorio**
# MAGIC    (cuando el proyecto se clonó desde GitHub como Git folder).
# MAGIC 3. Genera los dos Parquet a partir de los CSV de referencia (misma lógica de `GENERAR_PARQUET.py`).
# MAGIC 4. Crea las tablas de control.
# MAGIC
# MAGIC Es **idempotente**: se puede ejecutar varias veces (usa `IF NOT EXISTS`, no copia archivos que ya están
# MAGIC y no regenera Parquet que ya existe). No usa `DROP` en ningún caso.
# MAGIC
# MAGIC Si el proyecto **no** viene de GitHub (notebooks importados a mano), sube antes los archivos del ZIP del
# MAGIC docente al Volume `/Volumes/taller_etl_databricks/bronze/taller_retail/` conservando las subcarpetas.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

# MAGIC %md ## 1. Catálogo, esquemas y Volume
# MAGIC Si no se tienen permisos para crear el catálogo por código, se avisa y hay que crearlo a mano en *Catalog*.

# COMMAND ----------

if EN_DATABRICKS:
    try:
        spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOGO}")
    except Exception as e:
        print(f"No se pudo crear el catálogo {CATALOGO} por código ({type(e).__name__}). "
              f"Si no existe, créalo a mano en Catalog → Create catalog.")

for esq in [ESQ_BRONZE, ESQ_SILVER, ESQ_GOLD, ESQ_CONTROL]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOGO}.{esq}")

if EN_DATABRICKS:
    spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOGO}.{ESQ_BRONZE}.{VOLUMEN}")

print("Esquemas:", [ESQ_BRONZE, ESQ_SILVER, ESQ_GOLD, ESQ_CONTROL], "· Volume:", RUTA_BASE)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Archivos de origen en el Volume
# MAGIC Si faltan, se buscan en la carpeta `datos/` del repositorio y se copian al Volume conservando las subcarpetas.
# MAGIC Para ubicar el repositorio se prueban dos rutas (en serverless el directorio de trabajo no está garantizado):
# MAGIC la carpeta padre del directorio actual y la ruta del propio notebook.

# COMMAND ----------

import shutil

ARCHIVOS_ZIP = [
    "entrada_csv/ordenes_lote_01.csv",
    "entrada_csv/facturas_proveedor_puntoycoma.csv",
    "entrada_csv/devoluciones.csv",
    "entrada_json/clientes.jsonl",
    "entrada_json/pagos.jsonl",
    "entrada_parquet_fuente/productos_fuente.csv",
    "entrada_parquet_fuente/inventario_fuente.csv",
    "incremental/ordenes_cambios_lote_02.jsonl",
]


def ubicar_datos_repo():
    """Devuelve la ruta de la carpeta datos/ del repositorio, o None si el proyecto no vino de GitHub."""
    candidatos = [os.path.join(os.getcwd(), "..", "datos")]
    try:
        ruta_nb = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
        candidatos.append(f"/Workspace{os.path.dirname(os.path.dirname(ruta_nb))}/datos")
    except Exception:
        pass
    for c in candidatos:
        if os.path.exists(os.path.join(c, ARCHIVOS_ZIP[0])):
            return os.path.abspath(c)
    return None


faltantes = [a for a in ARCHIVOS_ZIP if not os.path.exists(f"{RUTA_BASE}/{a}")]
if faltantes:
    datos_repo = ubicar_datos_repo()
    if datos_repo is None:
        raise FileNotFoundError(
            f"Faltan archivos en {RUTA_BASE}: {faltantes}. No se encontró la carpeta datos/ del repositorio: "
            f"súbelos al Volume conservando las carpetas del ZIP.")
    print(f"Copiando {len(faltantes)} archivos desde {datos_repo} al Volume...")
    for rel in faltantes:
        destino = f"{RUTA_BASE}/{rel}"
        os.makedirs(os.path.dirname(destino), exist_ok=True)
        shutil.copyfile(os.path.join(datos_repo, rel), destino)
        print("  copiado", rel)

faltantes = [a for a in ARCHIVOS_ZIP if not os.path.exists(f"{RUTA_BASE}/{a}")]
assert not faltantes, f"Siguen faltando archivos en el Volume: {faltantes}"
print(f"Los {len(ARCHIVOS_ZIP)} archivos de origen están en el Volume.")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Generación de Parquet (productos e inventario)
# MAGIC Igual que `GENERAR_PARQUET.py`. Solo se genera si todavía no existe, para que la fuente Parquet
# MAGIC sea estable entre ejecuciones (si se regenerara en cada corrida, Bronze recibiría un archivo distinto).

# COMMAND ----------

def generar_parquet(csv_rel: str, parquet_rel: str):
    destino = f"{RUTA_BASE}/{parquet_rel}"
    if os.path.exists(destino):
        print(f"Ya existe, no se regenera: {parquet_rel}")
        return
    df = (spark.read.option("header", True).option("inferSchema", True)
          .csv(f"{RUTA_BASE}/{csv_rel}"))
    df.write.mode("overwrite").parquet(destino)
    print(f"Generado {parquet_rel}: {spark.read.parquet(destino).count()} filas")


generar_parquet("entrada_parquet_fuente/productos_fuente.csv", "entrada_parquet/productos.parquet")
generar_parquet("entrada_parquet_fuente/inventario_fuente.csv", "entrada_parquet/inventario.parquet")

# COMMAND ----------

# MAGIC %md ## 4. Tablas de control

# COMMAND ----------

for nombre, esquema in [(T_CTL_INGESTAS, ESQUEMA_CTL_INGESTAS), (T_CTL_CARGAS, ESQUEMA_CTL_CARGAS)]:
    if not existe_tabla(nombre):
        escribir_tabla(spark.createDataFrame([], esquema), nombre, modo="append")
        print("Creada", nombre)
    else:
        print("Ya existe", nombre)
