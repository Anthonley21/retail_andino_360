# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver: datos maestros (clientes, productos, inventario)
# MAGIC
# MAGIC **Fase C.** Las tablas maestras llegan como foto completa (snapshot), así que Silver se **recalcula
# MAGIC entero** desde el último lote Bronze de cada fuente. Recalcular desde Bronze es idempotente por
# MAGIC construcción: la misma entrada siempre produce la misma salida.
# MAGIC
# MAGIC Se procesan antes que las órdenes porque Silver de órdenes valida contra ellas (clave huérfana).
# MAGIC
# MAGIC Patrón por fuente: **normalizar → aplicar reglas → separar duplicados → escribir Silver + cuarentena → conciliar conteos**.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

RUN_ID = nuevo_run_id()
print("Silver maestros · run_id =", RUN_ID)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Clientes
# MAGIC
# MAGIC | Problema identificado | Acción | Resultado esperado |
# MAGIC |---|---|---|
# MAGIC | JSON anidado (`contact`, `address`) | Aplanar a columnas | Una fila por cliente con columnas simples |
# MAGIC | Ciudades con espacios y mayúsculas (`'  CUENCA '`) | `trim` + `initcap` | 7 ciudades canónicas (Quito, Guayaquil…) |
# MAGIC | Emails nulos | **Se aceptan** con `email_disponible = false` | El email no es necesario para vender; rechazar al cliente dejaría sus órdenes huérfanas |
# MAGIC | 2 clientes duplicados (copia exacta) | Se conserva uno, el otro va a cuarentena como `DUPLICADO` | `customer_id` único en Silver |
# MAGIC | ID o fecha de alta inválidos | Cuarentena con `reason_code` | Solo clientes identificables en Silver |

# COMMAND ----------

bz, lote_cli = bronze_ultimo_lote(tabla(ESQ_BRONZE, "clientes"))

cli = (bz.select(
        "*",
        F.upper(limpiar_texto("customer_id")).alias("c_customer_id"),
        limpiar_texto("name").alias("c_nombre"),
        F.lower(F.trim(F.col("contact.email"))).alias("c_email"),
        F.trim(F.col("contact.phone")).alias("c_telefono"),
        F.initcap(F.trim(F.col("address.city"))).alias("c_ciudad"),
        F.upper(F.trim(F.col("address.country"))).alias("c_pais"),
        parse_fecha("signup_at").alias("c_fecha_alta"),
        F.upper(limpiar_texto("segment")).alias("c_segmento"),
      ))

REGLAS_CLIENTES = [
    {"codigo": "CLI_ID_INVALIDO", "problema": "customer_id nulo o con formato distinto a Cnnnnn",
     "accion": "Cuarentena", "resultado": "Solo clientes identificables",
     "falla": F.col("c_customer_id").isNull() | ~F.col("c_customer_id").rlike(r"^C\d{5}$")},
    {"codigo": "CLI_FECHA_ALTA_INVALIDA", "problema": "signup_at no convertible a fecha",
     "accion": "Cuarentena", "resultado": "fecha_alta siempre tipada",
     "falla": F.col("c_fecha_alta").isNull()},
    {"codigo": "CLI_CIUDAD_FALTANTE", "problema": "Cliente sin ciudad",
     "accion": "Cuarentena", "resultado": "Toda venta se puede ubicar en una ciudad",
     "falla": F.col("c_ciudad").isNull()},
]
display(catalogo_reglas("clientes", REGLAS_CLIENTES))

# COMMAND ----------

COLS_NEG_CLI = ["c_customer_id", "c_nombre", "c_email", "c_telefono", "c_ciudad", "c_pais", "c_fecha_alta", "c_segmento"]
cli = aplicar_reglas(cli.withColumn("_row_hash", hash_fila(COLS_NEG_CLI)), REGLAS_CLIENTES)
cli_ok, cli_dup = separar_duplicados(cli.where(F.size("motivos") == 0), ["c_customer_id"], ["_row_hash", "_bronze_id"])
cli_rech = cli.where(F.size("motivos") > 0)

silver_clientes = cli_ok.select(
    F.col("c_customer_id").alias("customer_id"), F.col("c_nombre").alias("nombre"),
    F.col("c_email").alias("email"), F.col("c_email").isNotNull().alias("email_disponible"),
    F.col("c_telefono").alias("telefono"), F.col("c_ciudad").alias("ciudad"), F.col("c_pais").alias("pais"),
    F.col("c_fecha_alta").alias("fecha_alta"), F.col("c_segmento").alias("segmento"),
    "_row_hash", F.col("_batch_id"), "_source_file", "_ingest_ts", F.current_timestamp().alias("_silver_ts"))

ORIG_CLI = ["customer_id", "name", "contact", "address", "signup_at", "segment"]
cuar_cli = (a_cuarentena(cli_rech, "clientes", lote_cli, "RECHAZADO", "customer_id", ORIG_CLI)
            .unionByName(a_cuarentena(cli_dup, "clientes", lote_cli, "DUPLICADO", "customer_id", ORIG_CLI)))

escribir_tabla(silver_clientes, tabla(ESQ_SILVER, "clientes"))
guardar_cuarentena(cuar_cli, "clientes", lote_cli)
registrar_carga(RUN_ID, "silver", "clientes", lote_cli, bz.count(), silver_clientes.count(),
                cli_rech.count(), cli_dup.count(),
                detalle=f"{silver_clientes.where('NOT email_disponible').count()} clientes sin email (aceptados)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Productos (fuente Parquet)
# MAGIC
# MAGIC | Problema identificado | Acción | Resultado esperado |
# MAGIC |---|---|---|
# MAGIC | Tipos inferidos al generar el Parquet | Se re-tipan explícitamente (`decimal(12,2)`, `boolean`) | Esquema estable aunque cambie la inferencia |
# MAGIC | Precio o costo no positivo / ID inválido | Cuarentena | Catálogo confiable para valorar ventas |

# COMMAND ----------

bz, lote_prod = bronze_ultimo_lote(tabla(ESQ_BRONZE, "productos"))

prod = bz.select(
    "*",
    F.upper(F.trim(F.col("product_id").cast("string"))).alias("p_product_id"),
    F.trim(F.col("product_name").cast("string")).alias("p_nombre"),
    F.initcap(F.trim(F.col("category").cast("string"))).alias("p_categoria"),
    parse_decimal("unit_price_usd").alias("p_precio"),
    parse_decimal("cost_usd").alias("p_costo"),
    F.lower(F.col("active").cast("string")).isin("true", "1", "si").alias("p_activo"),
)

REGLAS_PRODUCTOS = [
    {"codigo": "PRO_ID_INVALIDO", "problema": "product_id nulo o distinto a Pnnnn", "accion": "Cuarentena",
     "resultado": "Clave de producto confiable", "falla": F.col("p_product_id").isNull() | ~F.col("p_product_id").rlike(r"^P\d{4}$")},
    {"codigo": "PRO_PRECIO_INVALIDO", "problema": "Precio de lista nulo o <= 0", "accion": "Cuarentena",
     "resultado": "Precio usable para valorar", "falla": F.col("p_precio").isNull() | (F.col("p_precio") <= 0)},
    {"codigo": "PRO_COSTO_INVALIDO", "problema": "Costo nulo o negativo", "accion": "Cuarentena",
     "resultado": "Margen calculable", "falla": F.col("p_costo").isNull() | (F.col("p_costo") < 0)},
]
display(catalogo_reglas("productos", REGLAS_PRODUCTOS))

COLS_NEG_PROD = ["p_product_id", "p_nombre", "p_categoria", "p_precio", "p_costo", "p_activo"]
prod = aplicar_reglas(prod.withColumn("_row_hash", hash_fila(COLS_NEG_PROD)), REGLAS_PRODUCTOS)
prod_ok, prod_dup = separar_duplicados(prod.where(F.size("motivos") == 0), ["p_product_id"], ["_row_hash", "_bronze_id"])
prod_rech = prod.where(F.size("motivos") > 0)

silver_productos = prod_ok.select(
    F.col("p_product_id").alias("product_id"), F.col("p_nombre").alias("nombre"),
    F.col("p_categoria").alias("categoria"), F.col("p_precio").alias("precio_lista"),
    F.col("p_costo").alias("costo"), F.col("p_activo").alias("activo"),
    "_row_hash", "_batch_id", "_source_file", "_ingest_ts", F.current_timestamp().alias("_silver_ts"))

ORIG_PROD = ["product_id", "product_name", "category", "unit_price_usd", "cost_usd", "active"]
cuar_prod = (a_cuarentena(prod_rech, "productos", lote_prod, "RECHAZADO", "product_id", ORIG_PROD)
             .unionByName(a_cuarentena(prod_dup, "productos", lote_prod, "DUPLICADO", "product_id", ORIG_PROD)))

escribir_tabla(silver_productos, tabla(ESQ_SILVER, "productos"))
guardar_cuarentena(cuar_prod, "productos", lote_prod)
registrar_carga(RUN_ID, "silver", "productos", lote_prod, bz.count(), silver_productos.count(),
                prod_rech.count(), prod_dup.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Inventario (fuente Parquet)
# MAGIC
# MAGIC | Problema identificado | Acción | Resultado esperado |
# MAGIC |---|---|---|
# MAGIC | `stock_qty` negativo (4 filas) | Cuarentena `INV_STOCK_NEGATIVO` | Un stock físico no puede ser negativo; se reporta para corregir en origen, no se “arregla” a 0 |
# MAGIC | `reserved_qty` mayor que el stock (sobre-reserva) | **Se acepta** con `sobre_reservado = true`; `disponible` se acota a 0 | Es un estado de negocio real (reservas pendientes), no un error de dato |
# MAGIC | Producto inexistente en catálogo | Cuarentena `INV_PRODUCTO_INEXISTENTE` | Integridad con `silver.productos` |

# COMMAND ----------

bz, lote_inv = bronze_ultimo_lote(tabla(ESQ_BRONZE, "inventario"))
productos_validos = silver_productos.select(F.col("product_id").alias("_pid_ok"))

inv = (bz.select(
        "*",
        F.upper(F.trim(F.col("product_id").cast("string"))).alias("i_product_id"),
        F.upper(F.trim(F.col("warehouse_id").cast("string"))).alias("i_bodega"),
        parse_entero("stock_qty").alias("i_stock"),
        parse_entero("reserved_qty").alias("i_reservado"),
        parse_fecha("snapshot_date").alias("i_fecha_corte"))
       .join(productos_validos, F.col("i_product_id") == F.col("_pid_ok"), "left"))

REGLAS_INVENTARIO = [
    {"codigo": "INV_CAMPOS_FALTANTES", "problema": "Producto, bodega, stock o fecha nulos", "accion": "Cuarentena",
     "resultado": "Filas completas", "falla": F.col("i_product_id").isNull() | F.col("i_bodega").isNull()
                                              | F.col("i_stock").isNull() | F.col("i_fecha_corte").isNull()},
    {"codigo": "INV_PRODUCTO_INEXISTENTE", "problema": "product_id no está en silver.productos", "accion": "Cuarentena",
     "resultado": "Integridad referencial", "falla": F.col("_pid_ok").isNull()},
    {"codigo": "INV_BODEGA_DESCONOCIDA", "problema": "Bodega fuera del catálogo UIO/GYE/CUE", "accion": "Cuarentena",
     "resultado": "Toda bodega se asocia a una ciudad", "falla": ~F.col("i_bodega").isin(list(BODEGAS))},
    {"codigo": "INV_STOCK_NEGATIVO", "problema": "Stock físico negativo", "accion": "Cuarentena (no se corrige a 0)",
     "resultado": "Stock reportado siempre >= 0", "falla": F.col("i_stock") < 0},
    {"codigo": "INV_RESERVA_NEGATIVA", "problema": "Cantidad reservada negativa", "accion": "Cuarentena",
     "resultado": "Reserva >= 0", "falla": F.col("i_reservado") < 0},
]
display(catalogo_reglas("inventario", REGLAS_INVENTARIO))

COLS_NEG_INV = ["i_product_id", "i_bodega", "i_stock", "i_reservado", "i_fecha_corte"]
inv = aplicar_reglas(inv.withColumn("_row_hash", hash_fila(COLS_NEG_INV)), REGLAS_INVENTARIO)
inv_ok, inv_dup = separar_duplicados(inv.where(F.size("motivos") == 0),
                                     ["i_product_id", "i_bodega", "i_fecha_corte"], ["_row_hash", "_bronze_id"])
inv_rech = inv.where(F.size("motivos") > 0)

silver_inventario = inv_ok.select(
    F.col("i_product_id").alias("product_id"), F.col("i_bodega").alias("bodega"),
    F.col("i_fecha_corte").alias("fecha_corte"), F.col("i_stock").alias("stock"),
    F.coalesce("i_reservado", F.lit(0)).alias("reservado"),
    F.greatest(F.col("i_stock") - F.coalesce("i_reservado", F.lit(0)), F.lit(0)).alias("disponible"),
    (F.coalesce("i_reservado", F.lit(0)) > F.col("i_stock")).alias("sobre_reservado"),
    "_row_hash", "_batch_id", "_source_file", "_ingest_ts", F.current_timestamp().alias("_silver_ts"))

ORIG_INV = ["product_id", "warehouse_id", "stock_qty", "snapshot_date", "reserved_qty"]
cuar_inv = (a_cuarentena(inv_rech, "inventario", lote_inv, "RECHAZADO", "product_id", ORIG_INV)
            .unionByName(a_cuarentena(inv_dup, "inventario", lote_inv, "DUPLICADO", "product_id", ORIG_INV)))

escribir_tabla(silver_inventario, tabla(ESQ_SILVER, "inventario"))
guardar_cuarentena(cuar_inv, "inventario", lote_inv)
registrar_carga(RUN_ID, "silver", "inventario", lote_inv, bz.count(), silver_inventario.count(),
                inv_rech.count(), inv_dup.count(),
                detalle=f"{silver_inventario.where('sobre_reservado').count()} filas sobre-reservadas (aceptadas)")
