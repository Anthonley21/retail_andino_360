# Databricks notebook source
# MAGIC %md
# MAGIC # 06 · Gold: modelo analítico
# MAGIC
# MAGIC **Fase E.** Modelo estrella pequeño, recalculado completo desde Silver en cada corrida
# MAGIC (determinista e idempotente; el volumen lo permite).
# MAGIC
# MAGIC | Tabla | Grano (una fila = …) |
# MAGIC |---|---|
# MAGIC | `dim_cliente` | un cliente |
# MAGIC | `dim_producto` | un producto |
# MAGIC | `dim_ciudad` | una ciudad (con su bodega, si tiene) |
# MAGIC | `fact_ventas` | **una orden** (cada orden tiene un solo producto en el origen) |
# MAGIC | `fact_pagos` | un evento de pago (aprobado o rechazado) |
# MAGIC | `fact_devoluciones` | una devolución |
# MAGIC | `fact_inventario` | producto × bodega × fecha de corte |
# MAGIC
# MAGIC ### Definiciones de negocio (se separan explícitamente)
# MAGIC | Métrica | Definición |
# MAGIC |---|---|
# MAGIC | Pedido registrado | Toda orden aceptada en Silver, cualquier estado |
# MAGIC | `monto_registrado` | `quantity × unit_price` de la orden, cualquier estado |
# MAGIC | Pedido entregado | `status = DELIVERED` |
# MAGIC | **Venta bruta** | `monto_registrado` solo de órdenes entregadas |
# MAGIC | Pedido pagado | Tiene **al menos un** pago `APPROVED` (un pago declinado no paga nada) |
# MAGIC | Monto cobrado | Suma de pagos `APPROVED` de la orden |
# MAGIC | Devolución aplicable | Devolución aceptada cuya orden está entregada |
# MAGIC | `monto_devuelto` | `cantidad_devuelta × unit_price` de la orden (precio al que se vendió) |
# MAGIC | **Venta neta** | Venta bruta − monto devuelto aplicable |
# MAGIC | Tasa de rechazo de pagos | Pagos `DECLINED` / pagos totales |
# MAGIC | Tasa de rechazo de calidad | Filas en cuarentena (RECHAZADO) / filas de origen, por fuente |
# MAGIC | Factura de proveedor | **No entra en ninguna métrica de ventas** |

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

s_ord = spark.table(tabla(ESQ_SILVER, "ordenes"))
s_cli = spark.table(tabla(ESQ_SILVER, "clientes"))
s_prod = spark.table(tabla(ESQ_SILVER, "productos"))
s_pag = spark.table(tabla(ESQ_SILVER, "pagos"))
s_dev = spark.table(tabla(ESQ_SILVER, "devoluciones"))
s_inv = spark.table(tabla(ESQ_SILVER, "inventario"))

# COMMAND ----------

# MAGIC %md ## Dimensiones

# COMMAND ----------

ciudades_bodega = spark.createDataFrame(list(BODEGAS.items()), "codigo_bodega string, ciudad string")
dim_ciudad = (s_cli.select("ciudad").union(ciudades_bodega.select("ciudad")).distinct()
              .join(ciudades_bodega, "ciudad", "left")
              .withColumn("ciudad_id", F.dense_rank().over(Window.orderBy("ciudad")))
              .select("ciudad_id", "ciudad", "codigo_bodega"))

dim_cliente = (s_cli.join(dim_ciudad.select("ciudad_id", "ciudad"), "ciudad", "left")
               .select("customer_id", "nombre", "email", "email_disponible", "telefono",
                       "ciudad_id", "ciudad", "pais", "segmento", "fecha_alta"))

dim_producto = s_prod.select("product_id", "nombre", "categoria", "precio_lista", "costo",
                             (F.col("precio_lista") - F.col("costo")).alias("margen_unitario"), "activo")

# COMMAND ----------

# MAGIC %md ## Hechos

# COMMAND ----------

pagos_por_orden = (s_pag.groupBy("order_id").agg(
    F.count("*").alias("n_pagos"),
    F.sum(F.when(F.col("estado") == "APPROVED", 1).otherwise(0)).alias("n_pagos_aprobados"),
    F.sum(F.when(F.col("estado") == "APPROVED", F.col("monto"))).cast("decimal(14,2)").alias("monto_cobrado")))

devol_por_orden = s_dev.groupBy("order_id").agg(F.sum("cantidad_devuelta").alias("cantidad_devuelta_total"))

fact_ventas = (s_ord
    .join(dim_cliente.select("customer_id", "ciudad_id"), "customer_id", "left")
    .join(pagos_por_orden, "order_id", "left")
    .join(devol_por_orden, "order_id", "left")
    .withColumn("es_entregado", F.col("status") == "DELIVERED")
    .withColumn("es_cancelado", F.col("status") == "CANCELLED")
    .withColumn("esta_pagado", F.coalesce(F.col("n_pagos_aprobados"), F.lit(0)) > 0)
    .withColumn("cantidad_devuelta",
                F.when(F.col("es_entregado"), F.coalesce("cantidad_devuelta_total", F.lit(0))).otherwise(F.lit(0)))
    .withColumn("monto_registrado", F.col("monto_linea"))
    .withColumn("venta_bruta", F.when(F.col("es_entregado"), F.col("monto_linea")).otherwise(F.lit(0)).cast("decimal(14,2)"))
    .withColumn("monto_devuelto", (F.col("cantidad_devuelta") * F.col("unit_price")).cast("decimal(14,2)"))
    .withColumn("venta_neta", (F.col("venta_bruta") - F.col("monto_devuelto")).cast("decimal(14,2)"))
    .select("order_id", "customer_id", "product_id", "ciudad_id", "order_date",
            F.date_format("order_date", "yyyy-MM").alias("anio_mes"), "status", "channel", "promotion_code",
            "quantity", "unit_price", "monto_registrado", "es_entregado", "es_cancelado",
            "venta_bruta", "cantidad_devuelta", "monto_devuelto", "venta_neta",
            "esta_pagado", F.coalesce("n_pagos", F.lit(0)).alias("n_pagos"),
            F.coalesce("n_pagos_aprobados", F.lit(0)).alias("n_pagos_aprobados"),
            F.coalesce("monto_cobrado", F.lit(0)).cast("decimal(14,2)").alias("monto_cobrado"),
            "event_ts", F.col("_batch_id").alias("ultimo_lote")))

fact_pagos = (s_pag.join(s_ord.select("order_id", "customer_id", "product_id"), "order_id", "left")
              .join(dim_cliente.select("customer_id", "ciudad_id"), "customer_id", "left")
              .select("payment_id", "order_id", "customer_id", "product_id", "ciudad_id",
                      F.to_date("event_ts").alias("fecha_pago"), "event_ts", "metodo", "proveedor", "estado",
                      (F.col("estado") == "APPROVED").alias("es_aprobado"), "monto"))

fact_devoluciones = (s_dev
    .join(s_ord.select("order_id", "customer_id", "product_id", "unit_price", "status"), "order_id", "left")
    .join(dim_cliente.select("customer_id", "ciudad_id"), "customer_id", "left")
    .select("return_id", "order_id", "customer_id", "product_id", "ciudad_id", "fecha_devolucion",
            "cantidad_devuelta", "motivo", "unit_price",
            (F.col("cantidad_devuelta") * F.col("unit_price")).cast("decimal(14,2)").alias("monto_devuelto"),
            (F.col("status") == "DELIVERED").alias("aplica_a_venta")))

fact_inventario = (s_inv.join(dim_ciudad.select("ciudad_id", F.col("codigo_bodega").alias("bodega")), "bodega", "left")
                   .select("product_id", "bodega", "ciudad_id", "fecha_corte", "stock", "reservado",
                           "disponible", "sobre_reservado"))

# COMMAND ----------

# MAGIC %md ## Escritura

# COMMAND ----------

GOLD = {
    "dim_ciudad": dim_ciudad, "dim_cliente": dim_cliente, "dim_producto": dim_producto,
    "fact_ventas": fact_ventas, "fact_pagos": fact_pagos,
    "fact_devoluciones": fact_devoluciones, "fact_inventario": fact_inventario,
}
for nombre, df in GOLD.items():
    escribir_tabla(df, tabla(ESQ_GOLD, nombre))
    print(f"{tabla(ESQ_GOLD, nombre)}: {spark.table(tabla(ESQ_GOLD, nombre)).count()} filas")

# COMMAND ----------

# MAGIC %md ## KPIs principales

# COMMAND ----------

fv = spark.table(tabla(ESQ_GOLD, "fact_ventas"))
fp = spark.table(tabla(ESQ_GOLD, "fact_pagos"))
kpis = fv.agg(
    F.count("*").alias("pedidos_registrados"),
    F.sum(F.col("es_entregado").cast("int")).alias("pedidos_entregados"),
    F.sum(F.col("esta_pagado").cast("int")).alias("pedidos_pagados"),
    F.sum("monto_registrado").alias("monto_registrado"),
    F.sum("venta_bruta").alias("venta_bruta"),
    F.sum("monto_devuelto").alias("devoluciones"),
    F.sum("venta_neta").alias("venta_neta"),
    F.sum("monto_cobrado").alias("monto_cobrado"),
).crossJoin(fp.agg(F.round(F.avg((~F.col("es_aprobado")).cast("double")) * 100, 2).alias("tasa_rechazo_pagos_pct")))
display(kpis)
