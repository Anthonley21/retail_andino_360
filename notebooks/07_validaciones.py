# Databricks notebook source
# MAGIC %md
# MAGIC # 07 · Validaciones, pruebas y trazabilidad
# MAGIC
# MAGIC **Fase F.** Pruebas automáticas que el Job ejecuta al final. Si alguna falla, el notebook lanza una
# MAGIC excepción y la ejecución del Job queda en rojo (observabilidad). Los resultados se guardan en
# MAGIC `control.ctl_pruebas` con el `run_id`, así se puede ver el historial.
# MAGIC
# MAGIC | # | Prueba | Qué demuestra |
# MAGIC |---|---|---|
# MAGIC | 1 | Conciliación de conteos por fuente y lote | `N_origen = N_aceptados + N_rechazados + N_duplicados` (sin pérdidas no explicadas) |
# MAGIC | 2 | Conciliación monetaria Silver vs Gold | Mismos importes bajo la misma definición, diferencia ≤ `TOLERANCIA_MONTO` |
# MAGIC | 3 | Idempotencia | Reejecutar un lote no inserta ni actualiza nada; sin órdenes duplicadas |
# MAGIC | 4 | Integridad referencial en Gold | Todo hecho apunta a dimensiones existentes |
# MAGIC | 5 | Unicidad de claves | Sin duplicados en Silver/Gold |
# MAGIC | 6 | Escenario: conversión de fecha | `dd/MM/yyyy` y `yyyy-MM-dd` → misma fecha; texto → cuarentena |
# MAGIC | 7 | Escenario: clave huérfana | `C99999`, `P9999`, `O999999` nunca llegan a Silver |
# MAGIC | 8 | Escenario: esquema cambiado | Campo desconocido preservado en Bronze; fila incompleta en cuarentena; columna nueva prevista cargada |
# MAGIC | 9 | Factura ≠ venta | Evidencia de que `order_reference` no identifica la venta |
# MAGIC
# MAGIC Al final: **traza de un pedido** desde el archivo de origen hasta Gold.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

RUN_ID = nuevo_run_id()
PEDIDO_TRAZA = obtener_widget("pedido_traza", "O000200")
resultados = []


def registrar(prueba: str, ok: bool, detalle: str, omitida: bool = False):
    estado = "OMITIDA" if omitida else ("OK" if ok else "FALLA")
    resultados.append((prueba, estado, detalle))
    print(f"[{estado}] {prueba}: {detalle}")


leer = lambda esq, n: spark.table(tabla(esq, n))
cuarentena = leer(ESQ_SILVER, "cuarentena")
lotes_ordenes = [r[0] for r in leer(ESQ_BRONZE, "ordenes").select("_batch_id").distinct().collect()]
lote_02_procesado = "lote_02" in lotes_ordenes

# COMMAND ----------

# MAGIC %md ## 1. Conciliación de conteos por fuente y lote
# MAGIC Origen = filas de la última ingesta Bronze del lote. Rechazados y duplicados = filas reales en cuarentena.
# MAGIC Aceptados = última carga registrada en la bitácora (para órdenes, Silver acumula varios lotes y no se puede contar directo).

# COMMAND ----------

ultima_carga = (leer(ESQ_CONTROL, "ctl_cargas")
                .withColumn("_rn", F.row_number().over(Window.partitionBy("fuente", "batch_id").orderBy(F.desc("carga_ts"))))
                .where("_rn = 1"))
filas_conc = []
for r in ultima_carga.collect():
    bz, _ = bronze_ultimo_lote(tabla(ESQ_BRONZE, r["fuente"]), r["batch_id"])
    n_origen = bz.count()
    q = cuarentena.where((F.col("fuente") == r["fuente"]) & (F.col("batch_id") == r["batch_id"]))
    n_rech = q.where("categoria = 'RECHAZADO'").count()
    n_dup = q.where("categoria = 'DUPLICADO'").count()
    n_acept = r["n_aceptados"]
    if r["fuente"] != "ordenes":   # snapshot: se puede contar directamente en Silver
        n_acept = leer(ESQ_SILVER, r["fuente"]).count()
    cuadra = n_origen == n_acept + n_rech + n_dup
    filas_conc.append((r["fuente"], r["batch_id"], n_origen, n_acept, n_rech, n_dup, cuadra))
    registrar(f"1. Conciliación conteos {r['fuente']}/{r['batch_id']}", cuadra,
              f"{n_origen} = {n_acept} + {n_rech} + {n_dup}")

tabla_conciliacion = spark.createDataFrame(
    filas_conc, "fuente string, batch_id string, n_origen long, n_aceptados long, n_rechazados long, n_duplicados long, cuadra boolean")
display(tabla_conciliacion.orderBy("fuente", "batch_id"))

# COMMAND ----------

# MAGIC %md ### Motivos de rechazo por fuente

# COMMAND ----------

display(cuarentena.groupBy("fuente", "batch_id", "categoria", "reason_code").count()
        .orderBy("fuente", "batch_id", F.desc("count")))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Conciliación monetaria Silver vs Gold
# MAGIC Se recalcula cada métrica desde Silver con la **misma definición** y se compara contra Gold.
# MAGIC Tolerancia: `0.01 USD` (los importes se guardan como `DECIMAL(…,2)`, así que la diferencia esperada es 0;
# MAGIC el centavo de margen cubre redondeos si se usa otra herramienta para el cálculo).

# COMMAND ----------

s_ord, s_pag, s_dev = leer(ESQ_SILVER, "ordenes"), leer(ESQ_SILVER, "pagos"), leer(ESQ_SILVER, "devoluciones")
fv, fp, fd = leer(ESQ_GOLD, "fact_ventas"), leer(ESQ_GOLD, "fact_pagos"), leer(ESQ_GOLD, "fact_devoluciones")

dev_aplicable_silver = (s_dev.join(s_ord.select("order_id", "unit_price", "status"), "order_id")
                        .where("status = 'DELIVERED'")
                        .agg(F.sum(F.col("cantidad_devuelta") * F.col("unit_price"))).first()[0])

comparaciones = [
    ("Monto registrado (todas las órdenes)", s_ord.agg(F.sum("monto_linea")).first()[0], fv.agg(F.sum("monto_registrado")).first()[0]),
    ("Venta bruta (entregadas)", s_ord.where("status = 'DELIVERED'").agg(F.sum("monto_linea")).first()[0], fv.agg(F.sum("venta_bruta")).first()[0]),
    ("Monto cobrado (pagos aprobados)", s_pag.where("estado = 'APPROVED'").agg(F.sum("monto")).first()[0], fv.agg(F.sum("monto_cobrado")).first()[0]),
    ("Pagos aprobados en fact_pagos", s_pag.where("estado = 'APPROVED'").agg(F.sum("monto")).first()[0], fp.where("es_aprobado").agg(F.sum("monto")).first()[0]),
    ("Devoluciones aplicables", dev_aplicable_silver, fv.agg(F.sum("monto_devuelto")).first()[0]),
    ("Devoluciones aplicables en fact_devoluciones", dev_aplicable_silver, fd.where("aplica_a_venta").agg(F.sum("monto_devuelto")).first()[0]),
]
filas_monto = []
for nombre, silver, gold in comparaciones:
    silver, gold = float(silver or 0), float(gold or 0)
    dif = round(abs(silver - gold), 4)
    filas_monto.append((nombre, silver, gold, dif, dif <= TOLERANCIA_MONTO))
    registrar(f"2. Conciliación monetaria: {nombre}", dif <= TOLERANCIA_MONTO,
              f"silver={silver:,.2f} gold={gold:,.2f} dif={dif}")

venta_neta = float(fv.agg(F.sum("venta_neta")).first()[0])
bruta, devol = filas_monto[1][2], filas_monto[4][2]
registrar("2. Venta neta = bruta − devoluciones", abs(venta_neta - (bruta - devol)) <= TOLERANCIA_MONTO,
          f"{venta_neta:,.2f} = {bruta:,.2f} − {devol:,.2f}")
display(spark.createDataFrame(filas_monto, "metrica string, silver double, gold double, diferencia double, dentro_tolerancia boolean"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Idempotencia
# MAGIC Para cada lote de órdenes procesado más de una vez, la **última** ejecución no debe haber insertado
# MAGIC ni actualizado filas. Además `fact_ventas` debe tener exactamente una fila por orden.

# COMMAND ----------

hist = leer(ESQ_CONTROL, "ctl_cargas").where("fuente = 'ordenes'")
display(hist.select("batch_id", "carga_ts", "n_origen", "n_aceptados", "n_rechazados", "n_duplicados",
                    "n_insertados", "n_actualizados", "n_sin_cambio", "n_ignorados_tardios", "detalle").orderBy("carga_ts"))

repetidos = hist.groupBy("batch_id").count().where("count > 1").collect()
if not repetidos:
    registrar("3. Idempotencia de reejecución", True, "Ningún lote se ha reejecutado todavía", omitida=True)
for r in repetidos:
    ult = (hist.where(F.col("batch_id") == r["batch_id"]).orderBy(F.desc("carga_ts")).first())
    ok = (ult["n_insertados"] or 0) == 0 and (ult["n_actualizados"] or 0) == 0
    registrar(f"3. Idempotencia {r['batch_id']} (ejecución #{r['count']})", ok,
              f"insertados={ult['n_insertados']} actualizados={ult['n_actualizados']} sin_cambio={ult['n_sin_cambio']}")

registrar("3. Una fila por orden en fact_ventas", fv.count() == fv.select("order_id").distinct().count(),
          f"{fv.count()} filas / {fv.select('order_id').distinct().count()} órdenes distintas")
registrar("3. Silver y Gold tienen las mismas órdenes", fv.count() == s_ord.count(), f"silver={s_ord.count()} gold={fv.count()}")

# COMMAND ----------

# MAGIC %md ## 4. Integridad referencial en Gold

# COMMAND ----------

def huerfanos(hecho, col, dim, col_dim):
    return hecho.join(dim.select(F.col(col_dim).alias("_k")), F.col(col) == F.col("_k"), "left_anti").count()

dc, dp = leer(ESQ_GOLD, "dim_cliente"), leer(ESQ_GOLD, "dim_producto")
for nombre, n in [
    ("fact_ventas → dim_cliente", huerfanos(fv, "customer_id", dc, "customer_id")),
    ("fact_ventas → dim_producto", huerfanos(fv, "product_id", dp, "product_id")),
    ("fact_ventas → dim_ciudad", fv.where("ciudad_id IS NULL").count()),
    ("fact_pagos → fact_ventas", huerfanos(fp, "order_id", fv, "order_id")),
    ("fact_devoluciones → fact_ventas", huerfanos(fd, "order_id", fv, "order_id")),
    ("fact_inventario → dim_producto", huerfanos(leer(ESQ_GOLD, "fact_inventario"), "product_id", dp, "product_id")),
]:
    registrar(f"4. Integridad {nombre}", n == 0, f"{n} huérfanos")

# COMMAND ----------

# MAGIC %md ## 5. Unicidad de claves

# COMMAND ----------

for esq, t, claves in [
    (ESQ_SILVER, "ordenes", ["order_id"]), (ESQ_SILVER, "clientes", ["customer_id"]),
    (ESQ_SILVER, "productos", ["product_id"]), (ESQ_SILVER, "pagos", ["payment_id"]),
    (ESQ_SILVER, "devoluciones", ["return_id"]), (ESQ_SILVER, "facturas_proveedor", ["invoice_id"]),
    (ESQ_SILVER, "inventario", ["product_id", "bodega", "fecha_corte"]),
    (ESQ_GOLD, "dim_cliente", ["customer_id"]), (ESQ_GOLD, "dim_producto", ["product_id"]),
    (ESQ_GOLD, "dim_ciudad", ["ciudad_id"]), (ESQ_GOLD, "fact_pagos", ["payment_id"]),
]:
    df = leer(esq, t)
    n_dup = df.groupBy(*claves).count().where("count > 1").count()
    registrar(f"5. Unicidad {esq}.{t}", n_dup == 0, f"{n_dup} claves repetidas")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Escenario: conversión de fecha
# MAGIC (a) Prueba unitaria de la función `parse_fecha` con casos controlados.
# MAGIC (b) Prueba sobre datos reales: una orden que llegó como `dd/MM/yyyy` quedó con la fecha correcta en Silver.

# COMMAND ----------

casos = spark.createDataFrame([("2026-09-03", "2026-09-03"), ("08/11/2026", "2026-11-08"), ("28/09/2026", "2026-09-28"),
                               ("fecha_desconocida", None), ("2026/13/45", None)], "entrada string, esperado string")
mal = casos.withColumn("obtenido", parse_fecha("entrada").cast("string")) \
           .where(~F.col("obtenido").eqNullSafe(F.col("esperado"))).count()
registrar("6a. parse_fecha con casos controlados", mal == 0, f"{mal} casos con resultado distinto al esperado")

muestra = (leer(ESQ_BRONZE, "ordenes").where(F.col("order_date").rlike(r"^\d{2}/\d{2}/\d{4}$"))
           .select("order_id", F.col("order_date").alias("fecha_origen"))
           .join(s_ord.select("order_id", "order_date"), "order_id").limit(5))
mal_real = muestra.where(F.date_format("order_date", "dd/MM/yyyy") != F.col("fecha_origen")).count()
registrar("6b. Fechas dd/MM/yyyy reales convertidas bien", muestra.count() > 0 and mal_real == 0,
          f"{muestra.count()} revisadas, {mal_real} incorrectas")
display(muestra)

n_fecha_inv = cuarentena.where("fuente = 'ordenes' AND reason_code = 'ORD_FECHA_INVALIDA'").count()
registrar("6c. Fechas no reconocibles van a cuarentena", n_fecha_inv > 0, f"{n_fecha_inv} órdenes con ORD_FECHA_INVALIDA")

# COMMAND ----------

# MAGIC %md ## 7. Escenario: clave huérfana

# COMMAND ----------

for nombre, cond_silver, codigo in [
    ("cliente C99999", s_ord.where("customer_id = 'C99999'"), "ORD_CLIENTE_HUERFANO"),
    ("producto P9999", s_ord.where("product_id = 'P9999'"), "ORD_PRODUCTO_HUERFANO"),
    ("pago a orden O999999", s_pag.where("order_id = 'O999999'"), "PAG_ORDEN_INEXISTENTE"),
    ("devolución a orden O999999", s_dev.where("order_id = 'O999999'"), "DEV_ORDEN_INEXISTENTE"),
]:
    en_silver = cond_silver.count()
    en_cuar = cuarentena.where(F.col("reason_code") == codigo).count()
    registrar(f"7. Huérfano {nombre}", en_silver == 0 and en_cuar > 0,
              f"{en_silver} en Silver, {en_cuar} en cuarentena con {codigo}")

# COMMAND ----------

# MAGIC %md ## 8. Escenario: esquema cambiado (lote_02)

# COMMAND ----------

if not lote_02_procesado:
    registrar("8. Esquema cambiado", True, "lote_02 aún no procesado", omitida=True)
else:
    bz2 = leer(ESQ_BRONZE, "ordenes").where("_batch_id = 'lote_02'")
    con_extra = bz2.where(F.size("_unknown_fields") > 0)
    registrar("8a. Campo no previsto preservado en Bronze", con_extra.count() > 0,
              f"{con_extra.count()} filas; campos: {[r[0] for r in con_extra.select(F.explode('_unknown_fields')).distinct().collect()]}")
    n_incomp = cuarentena.where("fuente = 'ordenes' AND batch_id = 'lote_02' AND reason_code = 'ORD_CAMPOS_FALTANTES'").count()
    registrar("8b. Filas incompletas del lote_02 en cuarentena", n_incomp > 0, f"{n_incomp} filas con ORD_CAMPOS_FALTANTES")
    n_promo = s_ord.where("promotion_code IS NOT NULL").count()
    registrar("8c. Columna nueva prevista (promotion_code) cargada en Silver", n_promo > 0, f"{n_promo} órdenes con promoción")
    display(cuarentena.where("fuente = 'ordenes' AND batch_id = 'lote_02'")
            .select("clave_registro", "reason_code", "motivos", "registro_original"))

# COMMAND ----------

# MAGIC %md ## 9. Evidencia: factura de proveedor ≠ venta

# COMMAND ----------

fac = leer(ESQ_SILVER, "facturas_proveedor")
cruce = fac.join(s_ord.select(F.col("order_id").alias("order_reference"), "customer_id", "monto_linea"), "order_reference", "left")
n_fac = cruce.count()
coincide_cliente = cruce.where("customer_ref = customer_id").count()
coincide_monto = cruce.where("abs(monto - monto_linea) <= 0.01").count()
registrar("9. Factura de proveedor no equivale a venta", True,
          f"de {n_fac} facturas: {coincide_cliente} coinciden en cliente y {coincide_monto} en monto con la orden referenciada "
          f"-> no se usan como ventas", omitida=False)

# COMMAND ----------

# MAGIC %md ## Resumen de pruebas

# COMMAND ----------

df_res = (spark.createDataFrame(resultados, "prueba string, estado string, detalle string")
          .withColumn("run_id", F.lit(RUN_ID)).withColumn("prueba_ts", F.current_timestamp()))
escribir_tabla(df_res, T_CTL_PRUEBAS, modo="append")
display(df_res)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Traza de un pedido de extremo a extremo
# MAGIC Cambia el widget `pedido_traza` para seguir otro pedido. Por defecto `O000200`: llegó en el lote_01
# MAGIC y se actualizó en el lote_02 (estado y código de promoción).

# COMMAND ----------

print(f"=== Traza del pedido {PEDIDO_TRAZA} ===")
print("1) Bronze (todas las versiones recibidas, con archivo y lote de origen)")
display(leer(ESQ_BRONZE, "ordenes").where(F.upper(F.trim("order_id")) == PEDIDO_TRAZA)
        .select("_batch_id", "_source_file", "_ingest_ts", "order_date", "quantity", "unit_price", "status",
                "last_updated_at", "promotion_code", "_raw_record"))
print("2) Cuarentena (si alguna versión fue rechazada o duplicada)")
display(cuarentena.where(F.col("clave_registro") == PEDIDO_TRAZA))
print("3) Silver (versión vigente tras el MERGE)")
display(s_ord.where(F.col("order_id") == PEDIDO_TRAZA))
print("4) Pagos y devoluciones asociados")
display(s_pag.where(F.col("order_id") == PEDIDO_TRAZA))
display(s_dev.where(F.col("order_id") == PEDIDO_TRAZA))
print("5) Gold (fila del hecho de ventas)")
display(fv.where(F.col("order_id") == PEDIDO_TRAZA))

# COMMAND ----------

fallas = [r for r in resultados if r[1] == "FALLA"]
if fallas:
    raise AssertionError(f"{len(fallas)} pruebas fallaron: {[f[0] for f in fallas]}")
print(f"Todas las pruebas pasaron ({len(resultados)} ejecutadas).")
