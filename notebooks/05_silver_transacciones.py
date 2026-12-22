# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Silver: pagos, devoluciones y facturas de proveedor
# MAGIC
# MAGIC **Fase C.** Estas fuentes dependen de las órdenes (claves foráneas), por eso corren después de `04`.
# MAGIC Se **recalculan completas** en cada ejecución contra el estado actual de `silver.ordenes`.
# MAGIC Ventaja: si una orden sale de cuarentena en un lote posterior, sus pagos y devoluciones
# MAGIC se aceptan solos en la siguiente corrida, sin lógica especial de reproceso.
# MAGIC
# MAGIC Para las referencias a órdenes se distinguen **dos casos** (no es lo mismo para el negocio):
# MAGIC * `*_ORDEN_INEXISTENTE`: la orden no aparece en ningún lote de Bronze (ej. `O999999`).
# MAGIC * `*_ORDEN_EN_CUARENTENA`: la orden existe en origen pero fue rechazada por calidad; se podrá aceptar si se corrige.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

RUN_ID = nuevo_run_id()
ordenes_silver = spark.table(tabla(ESQ_SILVER, "ordenes"))
ordenes_bronze = (spark.table(tabla(ESQ_BRONZE, "ordenes"))
                  .select(F.upper(F.trim("order_id")).alias("_oid_bronze")).distinct())
ref_ordenes = (ordenes_silver.select(F.col("order_id").alias("_oid_silver"), F.col("quantity").alias("_qty_orden"),
                                     F.col("order_date").alias("_fecha_orden")))
print("Silver transacciones · run_id =", RUN_ID)


def con_referencia_orden(df: DataFrame, col_orden: str) -> DataFrame:
    return (df.join(ref_ordenes, F.col(col_orden) == F.col("_oid_silver"), "left")
              .join(ordenes_bronze, F.col(col_orden) == F.col("_oid_bronze"), "left"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Pagos
# MAGIC
# MAGIC | Problema identificado | Acción | Resultado esperado |
# MAGIC |---|---|---|
# MAGIC | JSON anidado (`payment`, `gateway`) | Aplanar | Columnas simples |
# MAGIC | Importe nulo (39) | Cuarentena `PAG_IMPORTE_NULO` | No se inventa un monto |
# MAGIC | Pago `DECLINED` | **Se acepta**: es un estado válido, no un error | Permite medir la tasa de rechazo de pagos |
# MAGIC | Orden inexistente (`O999999`) | Cuarentena `PAG_ORDEN_INEXISTENTE` | Todo pago en Silver apunta a una orden conocida |
# MAGIC | Varios pagos por orden (reintentos) | Se conservan todos; el grano es **el evento de pago** | La agregación por orden se hace en Gold |

# COMMAND ----------

bz, lote_pag = bronze_ultimo_lote(tabla(ESQ_BRONZE, "pagos"))

pag = con_referencia_orden(bz.select(
        "*",
        F.upper(limpiar_texto("payment_id")).alias("g_payment_id"),
        F.upper(limpiar_texto("order_id")).alias("g_order_id"),
        parse_timestamp("event_time").alias("g_event_ts"),
        F.lower(F.trim(F.col("payment.method"))).alias("g_metodo"),
        parse_decimal("payment.amount").alias("g_monto"),
        F.upper(F.trim(F.col("payment.currency"))).alias("g_moneda"),
        F.upper(F.trim(F.col("gateway.provider"))).alias("g_proveedor"),
        F.upper(F.trim(F.col("gateway.response"))).alias("g_estado")), "g_order_id")

REGLAS_PAGOS = [
    {"codigo": "PAG_CAMPOS_FALTANTES", "problema": "payment_id u order_id nulos", "accion": "Cuarentena",
     "resultado": "Pagos identificables", "falla": F.col("g_payment_id").isNull() | F.col("g_order_id").isNull()},
    {"codigo": "PAG_FECHA_INVALIDA", "problema": "event_time no convertible", "accion": "Cuarentena",
     "resultado": "Fecha de pago tipada", "falla": F.col("g_event_ts").isNull()},
    {"codigo": "PAG_IMPORTE_NULO", "problema": "amount nulo o no numérico", "accion": "Cuarentena",
     "resultado": "No se imputan montos", "falla": F.col("g_monto").isNull()},
    {"codigo": "PAG_IMPORTE_NO_POSITIVO", "problema": "amount <= 0", "accion": "Cuarentena",
     "resultado": "Montos positivos", "falla": F.col("g_monto") <= 0},
    {"codigo": "PAG_ESTADO_INVALIDO", "problema": "Respuesta de pasarela fuera de APPROVED/DECLINED",
     "accion": "Cuarentena", "resultado": "2 estados canónicos", "falla": ~F.col("g_estado").isin(ESTADOS_PAGO)},
    {"codigo": "PAG_MONEDA_NO_SOPORTADA", "problema": "Moneda distinta de USD", "accion": "Cuarentena",
     "resultado": "Montos comparables", "falla": ~F.col("g_moneda").isin(MONEDAS)},
    {"codigo": "PAG_ORDEN_INEXISTENTE", "problema": "order_id no existe en ningún lote de origen",
     "accion": "Cuarentena", "resultado": "Sin pagos huérfanos",
     "falla": F.col("g_order_id").isNotNull() & F.col("_oid_bronze").isNull()},
    {"codigo": "PAG_ORDEN_EN_CUARENTENA", "problema": "La orden existe pero fue rechazada por calidad",
     "accion": "Cuarentena; se acepta sola cuando la orden se corrija",
     "resultado": "Integridad con silver.ordenes",
     "falla": F.col("_oid_bronze").isNotNull() & F.col("_oid_silver").isNull()},
]
display(catalogo_reglas("pagos", REGLAS_PAGOS))

COLS_NEG_PAG = ["g_payment_id", "g_order_id", "g_event_ts", "g_metodo", "g_monto", "g_moneda", "g_proveedor", "g_estado"]
pag = aplicar_reglas(pag.withColumn("_row_hash", hash_fila(COLS_NEG_PAG)), REGLAS_PAGOS)
pag_ok, pag_dup = separar_duplicados(pag.where(F.size("motivos") == 0), ["g_payment_id"], ["_row_hash", "_bronze_id"])
pag_rech = pag.where(F.size("motivos") > 0)

silver_pagos = pag_ok.select(
    F.col("g_payment_id").alias("payment_id"), F.col("g_order_id").alias("order_id"),
    F.col("g_event_ts").alias("event_ts"), F.col("g_metodo").alias("metodo"), F.col("g_monto").alias("monto"),
    F.col("g_moneda").alias("moneda"), F.col("g_proveedor").alias("proveedor"), F.col("g_estado").alias("estado"),
    "_row_hash", "_batch_id", "_source_file", "_ingest_ts", F.current_timestamp().alias("_silver_ts"))

ORIG_PAG = ["payment_id", "order_id", "event_time", "payment", "gateway"]
cuar_pag = (a_cuarentena(pag_rech, "pagos", lote_pag, "RECHAZADO", "payment_id", ORIG_PAG)
            .unionByName(a_cuarentena(pag_dup, "pagos", lote_pag, "DUPLICADO", "payment_id", ORIG_PAG)))

escribir_tabla(silver_pagos, tabla(ESQ_SILVER, "pagos"))
guardar_cuarentena(cuar_pag, "pagos", lote_pag)
registrar_carga(RUN_ID, "silver", "pagos", lote_pag, bz.count(), silver_pagos.count(), pag_rech.count(), pag_dup.count(),
                detalle=f"{silver_pagos.where(F.col('estado') == 'DECLINED').count()} pagos DECLINED (aceptados)")

# COMMAND ----------

# MAGIC %md
# MAGIC ## Devoluciones
# MAGIC
# MAGIC | Problema identificado | Acción | Resultado esperado |
# MAGIC |---|---|---|
# MAGIC | Devoluciones parciales (varias por orden) | Se acepta cada una mientras el **acumulado** no supere la cantidad vendida | Nunca se devuelve más de lo vendido |
# MAGIC | Devolución que excede lo vendido | Cuarentena `DEV_EXCEDE_CANTIDAD` (solo la que rompe el límite) | Las anteriores de la misma orden se conservan |
# MAGIC | Orden inexistente | Cuarentena `DEV_ORDEN_INEXISTENTE` | Sin devoluciones huérfanas |
# MAGIC | Devolución anterior a la orden | Cuarentena `DEV_FECHA_INCOHERENTE` | Orden temporal lógica |
# MAGIC | Devolución sobre orden no entregada | **Se acepta en Silver**; Gold solo la descuenta si la orden está `DELIVERED` | El estado de la orden puede cambiar en un lote posterior; decidirlo en Silver congelaría una foto vieja |

# COMMAND ----------

bz, lote_dev = bronze_ultimo_lote(tabla(ESQ_BRONZE, "devoluciones"))

dev = con_referencia_orden(bz.select(
        "*",
        F.upper(limpiar_texto("return_id")).alias("d_return_id"),
        F.upper(limpiar_texto("order_id")).alias("d_order_id"),
        parse_fecha("return_date").alias("d_fecha"),
        parse_entero("quantity_returned").alias("d_cantidad"),
        F.lower(limpiar_texto("reason")).alias("d_motivo")), "d_order_id")

# Acumulado por orden en orden cronológico (desempate determinista por return_id)
w_acum = Window.partitionBy("d_order_id").orderBy("d_fecha", "d_return_id").rowsBetween(Window.unboundedPreceding, 0)
dev = dev.withColumn("d_acumulado", F.sum(F.when(F.col("d_cantidad") > 0, F.col("d_cantidad")).otherwise(0)).over(w_acum))

REGLAS_DEVOLUCIONES = [
    {"codigo": "DEV_CAMPOS_FALTANTES", "problema": "return_id u order_id nulos", "accion": "Cuarentena",
     "resultado": "Devoluciones identificables", "falla": F.col("d_return_id").isNull() | F.col("d_order_id").isNull()},
    {"codigo": "DEV_FECHA_INVALIDA", "problema": "return_date no convertible", "accion": "Cuarentena",
     "resultado": "Fecha tipada", "falla": F.col("d_fecha").isNull()},
    {"codigo": "DEV_CANTIDAD_INVALIDA", "problema": "Cantidad devuelta nula, no entera o <= 0", "accion": "Cuarentena",
     "resultado": "Cantidad positiva", "falla": F.col("d_cantidad").isNull() | (F.col("d_cantidad") <= 0)},
    {"codigo": "DEV_ORDEN_INEXISTENTE", "problema": "order_id no existe en ningún lote", "accion": "Cuarentena",
     "resultado": "Sin huérfanas", "falla": F.col("d_order_id").isNotNull() & F.col("_oid_bronze").isNull()},
    {"codigo": "DEV_ORDEN_EN_CUARENTENA", "problema": "La orden existe pero está en cuarentena", "accion": "Cuarentena",
     "resultado": "Se acepta cuando la orden se corrija",
     "falla": F.col("_oid_bronze").isNotNull() & F.col("_oid_silver").isNull()},
    {"codigo": "DEV_FECHA_INCOHERENTE", "problema": "Devolución anterior a la fecha de la orden", "accion": "Cuarentena",
     "resultado": "Cronología válida", "falla": F.col("d_fecha") < F.col("_fecha_orden")},
    {"codigo": "DEV_EXCEDE_CANTIDAD", "problema": "El acumulado devuelto supera la cantidad vendida",
     "accion": "Cuarentena de la devolución que rompe el límite", "resultado": "Devuelto <= vendido por orden",
     "falla": F.col("d_acumulado") > F.col("_qty_orden")},
]
display(catalogo_reglas("devoluciones", REGLAS_DEVOLUCIONES))

COLS_NEG_DEV = ["d_return_id", "d_order_id", "d_fecha", "d_cantidad", "d_motivo"]
dev = aplicar_reglas(dev.withColumn("_row_hash", hash_fila(COLS_NEG_DEV)), REGLAS_DEVOLUCIONES)
dev_ok, dev_dup = separar_duplicados(dev.where(F.size("motivos") == 0), ["d_return_id"], ["_row_hash", "_bronze_id"])
dev_rech = dev.where(F.size("motivos") > 0)

silver_devoluciones = dev_ok.select(
    F.col("d_return_id").alias("return_id"), F.col("d_order_id").alias("order_id"),
    F.col("d_fecha").alias("fecha_devolucion"), F.col("d_cantidad").alias("cantidad_devuelta"),
    F.col("d_motivo").alias("motivo"),
    "_row_hash", "_batch_id", "_source_file", "_ingest_ts", F.current_timestamp().alias("_silver_ts"))

ORIG_DEV = ["return_id", "order_id", "return_date", "quantity_returned", "reason"]
cuar_dev = (a_cuarentena(dev_rech, "devoluciones", lote_dev, "RECHAZADO", "return_id", ORIG_DEV)
            .unionByName(a_cuarentena(dev_dup, "devoluciones", lote_dev, "DUPLICADO", "return_id", ORIG_DEV)))

escribir_tabla(silver_devoluciones, tabla(ESQ_SILVER, "devoluciones"))
guardar_cuarentena(cuar_dev, "devoluciones", lote_dev)
registrar_carga(RUN_ID, "silver", "devoluciones", lote_dev, bz.count(), silver_devoluciones.count(),
                dev_rech.count(), dev_dup.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Facturas de proveedor
# MAGIC
# MAGIC **Una factura de proveedor NO es una venta al cliente.** Es un documento de compra con su propio grano
# MAGIC (una factura emitida por un proveedor). Se conserva en su propia tabla y **nunca** se suma a las ventas.
# MAGIC En `07_validaciones` se muestra la evidencia: el `customer_ref` de la factura no coincide con el cliente
# MAGIC de la orden referenciada, así que `order_reference` no prueba que sea la misma transacción.
# MAGIC
# MAGIC | Problema identificado | Acción | Resultado esperado |
# MAGIC |---|---|---|
# MAGIC | Separador `;` y coma decimal (`355,69`) | Lectura con `sep=';'` en Bronze; `parse_decimal` en Silver | `monto` DECIMAL |
# MAGIC | Fecha `dd/MM/yyyy` | `parse_fecha` | `fecha_emision` DATE |
# MAGIC | Estado con mayúsculas mezcladas (`PAID`/`paid`) | `upper(trim)` | PAID / PENDING / REJECTED |

# COMMAND ----------

bz, lote_fac = bronze_ultimo_lote(tabla(ESQ_BRONZE, "facturas_proveedor"))

fac = bz.select(
    "*",
    F.upper(limpiar_texto("invoice_id")).alias("f_invoice_id"),
    F.upper(limpiar_texto("customer_ref")).alias("f_customer_ref"),
    F.upper(limpiar_texto("order_reference")).alias("f_order_reference"),
    parse_fecha("issued_at").alias("f_fecha"),
    parse_decimal("amount_local").alias("f_monto"),
    F.upper(limpiar_texto("payment_state")).alias("f_estado"))

REGLAS_FACTURAS = [
    {"codigo": "FAC_CAMPOS_FALTANTES", "problema": "invoice_id nulo", "accion": "Cuarentena",
     "resultado": "Facturas identificables", "falla": F.col("f_invoice_id").isNull()},
    {"codigo": "FAC_FECHA_INVALIDA", "problema": "issued_at no convertible", "accion": "Cuarentena",
     "resultado": "Fecha tipada", "falla": F.col("f_fecha").isNull()},
    {"codigo": "FAC_IMPORTE_INVALIDO", "problema": "Importe nulo, no numérico o <= 0", "accion": "Cuarentena",
     "resultado": "Monto positivo", "falla": F.col("f_monto").isNull() | (F.col("f_monto") <= 0)},
    {"codigo": "FAC_ESTADO_INVALIDO", "problema": "Estado fuera de PAID/PENDING/REJECTED", "accion": "Cuarentena",
     "resultado": "3 estados canónicos", "falla": ~F.col("f_estado").isin(ESTADOS_FACTURA)},
]
display(catalogo_reglas("facturas_proveedor", REGLAS_FACTURAS))

COLS_NEG_FAC = ["f_invoice_id", "f_customer_ref", "f_order_reference", "f_fecha", "f_monto", "f_estado"]
fac = aplicar_reglas(fac.withColumn("_row_hash", hash_fila(COLS_NEG_FAC)), REGLAS_FACTURAS)
fac_ok, fac_dup = separar_duplicados(fac.where(F.size("motivos") == 0), ["f_invoice_id"], ["_row_hash", "_bronze_id"])
fac_rech = fac.where(F.size("motivos") > 0)

silver_facturas = fac_ok.select(
    F.col("f_invoice_id").alias("invoice_id"), F.col("f_customer_ref").alias("customer_ref"),
    F.col("f_order_reference").alias("order_reference"), F.col("f_fecha").alias("fecha_emision"),
    F.col("f_monto").alias("monto"), F.col("f_estado").alias("estado"),
    "_row_hash", "_batch_id", "_source_file", "_ingest_ts", F.current_timestamp().alias("_silver_ts"))

ORIG_FAC = ["invoice_id", "customer_ref", "order_reference", "issued_at", "amount_local", "payment_state"]
cuar_fac = (a_cuarentena(fac_rech, "facturas_proveedor", lote_fac, "RECHAZADO", "invoice_id", ORIG_FAC)
            .unionByName(a_cuarentena(fac_dup, "facturas_proveedor", lote_fac, "DUPLICADO", "invoice_id", ORIG_FAC)))

escribir_tabla(silver_facturas, tabla(ESQ_SILVER, "facturas_proveedor"))
guardar_cuarentena(cuar_fac, "facturas_proveedor", lote_fac)
registrar_carga(RUN_ID, "silver", "facturas_proveedor", lote_fac, bz.count(), silver_facturas.count(),
                fac_rech.count(), fac_dup.count())
