-- =====================================================================================
-- Dashboard Retail Andino 360 (Databricks AI/BI Dashboard)
-- Cada bloque es un "dataset" del dashboard. Crear el dashboard en:
--   Workspace > New > Dashboard > Data > Create from SQL  (pegar una consulta por dataset)
-- Filtros sugeridos (se configuran en el lienzo sobre los campos del dataset ds_ventas):
--   ciudad, categoria, channel, anio_mes (o rango de order_date)
-- =====================================================================================


-- ds_kpis · Contadores principales (widgets tipo "Counter")
-- Pedido registrado ≠ pedido entregado ≠ pedido pagado: se muestran por separado a propósito.
SELECT
  COUNT(*)                                           AS pedidos_registrados,
  SUM(CAST(es_entregado AS INT))                     AS pedidos_entregados,
  SUM(CAST(esta_pagado  AS INT))                     AS pedidos_pagados,
  ROUND(SUM(monto_registrado), 2)                    AS monto_registrado,
  ROUND(SUM(venta_bruta), 2)                         AS venta_bruta,
  ROUND(SUM(monto_devuelto), 2)                      AS devoluciones,
  ROUND(SUM(venta_neta), 2)                          AS venta_neta,
  ROUND(SUM(monto_cobrado), 2)                       AS monto_cobrado,
  (SELECT ROUND(100 * AVG(CASE WHEN es_aprobado THEN 0 ELSE 1 END), 2)
     FROM taller_etl_databricks.gold.fact_pagos)                 AS tasa_rechazo_pagos_pct
FROM taller_etl_databricks.gold.fact_ventas;


-- ds_ventas · Detalle para gráficos y filtros (barras por ciudad/categoría, línea por mes)
SELECT
  v.order_id, v.order_date, v.anio_mes, v.status, v.channel,
  c.ciudad, c.segmento, p.categoria, p.nombre AS producto,
  v.quantity, v.monto_registrado, v.venta_bruta, v.monto_devuelto, v.venta_neta,
  v.esta_pagado, v.monto_cobrado
FROM taller_etl_databricks.gold.fact_ventas v
JOIN taller_etl_databricks.gold.dim_cliente  c ON v.customer_id = c.customer_id
JOIN taller_etl_databricks.gold.dim_producto p ON v.product_id  = p.product_id;


-- ds_pagos · Pagos por estado y método (barras apiladas)
SELECT f.fecha_pago, f.metodo, f.proveedor, f.estado, c.ciudad,
       COUNT(*) AS n_pagos, ROUND(SUM(f.monto), 2) AS monto
FROM taller_etl_databricks.gold.fact_pagos f
LEFT JOIN taller_etl_databricks.gold.dim_cliente c ON f.customer_id = c.customer_id
GROUP BY ALL;


-- ds_devoluciones · Devoluciones por motivo, separando las que descuentan venta
SELECT motivo, aplica_a_venta,
       COUNT(*) AS n_devoluciones, SUM(cantidad_devuelta) AS unidades,
       ROUND(SUM(monto_devuelto), 2) AS monto
FROM taller_etl_databricks.gold.fact_devoluciones
GROUP BY ALL;


-- ds_inventario · Stock disponible por ciudad/bodega y categoría
SELECT d.ciudad, i.bodega, p.categoria,
       SUM(i.stock) AS stock, SUM(i.reservado) AS reservado, SUM(i.disponible) AS disponible,
       SUM(CAST(i.sobre_reservado AS INT)) AS productos_sobre_reservados
FROM taller_etl_databricks.gold.fact_inventario i
JOIN taller_etl_databricks.gold.dim_ciudad   d ON i.ciudad_id  = d.ciudad_id
JOIN taller_etl_databricks.gold.dim_producto p ON i.product_id = p.product_id
GROUP BY ALL;


-- ds_calidad · ADVERTENCIA DE COBERTURA (tabla visible en el dashboard)
-- Muestra qué porcentaje del origen llegó a Silver. Los KPIs se calculan SOLO con lo aceptado.
WITH ultima AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY fuente, batch_id ORDER BY carga_ts DESC) AS rn
  FROM taller_etl_databricks.control.ctl_cargas
)
SELECT fuente, batch_id, n_origen, n_aceptados, n_rechazados, n_duplicados,
       ROUND(100 * n_aceptados / n_origen, 1) AS cobertura_pct,
       CASE WHEN n_aceptados / n_origen < 0.95
            THEN 'Cobertura menor al 95%: los indicadores de esta fuente están subestimados'
            ELSE 'OK' END AS advertencia
FROM ultima WHERE rn = 1
ORDER BY cobertura_pct;


-- ds_motivos_rechazo · Motivos de cuarentena (barras horizontales)
SELECT fuente, categoria, reason_code, COUNT(*) AS filas
FROM taller_etl_databricks.silver.cuarentena
GROUP BY ALL
ORDER BY filas DESC;
