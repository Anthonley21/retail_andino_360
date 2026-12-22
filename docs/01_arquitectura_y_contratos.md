# Retail Andino 360 · Arquitectura, contratos y reglas

Entregable de la **Fase A (Descubrimiento)**: arquitectura, grano, diccionario de fuentes, matriz
fuente → regla → destino y políticas de aceptación/rechazo.

## 1. Arquitectura

```mermaid
flowchart LR
  subgraph Volume["UC Volume /Volumes/taller_etl_databricks/bronze/taller_retail"]
    A1[entrada_csv/*.csv]
    A2[entrada_json/*.jsonl]
    A3[entrada_parquet_fuente/*.csv] -->|01_setup genera| A4[entrada_parquet/*.parquet]
    A5[incremental/*.jsonl]
  end
  subgraph Bronze["bronze.* (append, todo STRING + metadatos)"]
    B[ordenes · clientes · productos · inventario · pagos · devoluciones · facturas_proveedor]
  end
  subgraph Silver["silver.* (tipado, validado)"]
    S1[maestros: clientes · productos · inventario<br/>recalculo completo]
    S2[ordenes<br/>MERGE incremental]
    S3[pagos · devoluciones · facturas_proveedor<br/>recalculo completo]
    Q[(cuarentena<br/>reason_code + registro original)]
  end
  subgraph Gold["gold.* (modelo estrella)"]
    D[dim_cliente · dim_producto · dim_ciudad]
    F[fact_ventas · fact_pagos · fact_devoluciones · fact_inventario]
  end
  C[(control.ctl_ingestas · ctl_cargas · ctl_pruebas)]
  A1 & A2 & A4 & A5 --> B
  B --> S1 --> S2 --> S3
  S1 & S2 & S3 -.rechazos.-> Q
  S1 & S2 & S3 --> D & F
  F --> DB[Dashboard AI/BI]
  B & S2 & F -.bitácora.-> C
```

**Orquestación (Lakeflow Job):** `01_setup → 02_bronze → 03_silver_maestros → 04_silver_ordenes → 05_silver_transacciones → 06_gold → 07_validaciones`, con el parámetro `batch_id`.

| Capa | Estrategia de escritura | Motivo |
|---|---|---|
| Bronze | `append`; si el archivo del lote ya se ingirió se omite | Histórico intacto; repetir un lote no duplica Bronze |
| Silver maestros y transacciones | Recalculo completo desde el último lote Bronze | Son snapshots; recalcular es idempotente por construcción |
| Silver órdenes | `MERGE` por `order_id` con precedencia por `event_ts` | Es la única fuente con CDC (lote_02) |
| Cuarentena | `replaceWhere` por `(fuente, batch_id)` | Reprocesar un lote reemplaza su cuarentena, no la duplica |
| Gold | Recalculo completo desde Silver | Determinista y fácil de conciliar |
| Control | `append` | Evidencia de todas las ejecuciones |

## 2. Diccionario de fuentes

| Fuente | Formato / separador | Codificación | Filas | Clave | Grano | Periodicidad supuesta |
|---|---|---|---|---|---|---|
| ordenes_lote_01.csv | CSV `,` | UTF-8 con BOM | 5.006 | `order_id` | 1 orden (1 producto) | Carga inicial |
| ordenes_cambios_lote_02.jsonl | JSONL plano | UTF-8 | 153 | `order_id` + `last_updated_at` | 1 evento de cambio | Diaria (CDC) |
| clientes.jsonl | JSONL anidado (`contact`, `address`) | UTF-8 | 502 | `customer_id` | 1 cliente | Snapshot |
| pagos.jsonl | JSONL anidado (`payment`, `gateway`) | UTF-8 | 4.600 | `payment_id` | 1 intento de pago | Por evento |
| devoluciones.csv | CSV `,` | UTF-8 con BOM | 220 | `return_id` | 1 devolución (parcial) | Por evento |
| facturas_proveedor_puntoycoma.csv | CSV `;`, coma decimal | UTF-8 con BOM | 300 | `invoice_id` | 1 factura de **proveedor** | Por evento |
| productos.parquet | Parquet (generado) | — | 80 | `product_id` | 1 producto | Snapshot |
| inventario.parquet | Parquet (generado) | — | 240 | `product_id + warehouse_id + snapshot_date` | producto × bodega × día | Snapshot diario |

### Tipos esperados y nulabilidad (Silver)

| Tabla | Columna | Tipo | Nulo | Nota |
|---|---|---|---|---|
| ordenes | order_id, customer_id, product_id | string | No | FK a clientes y productos |
| ordenes | order_date | date | No | Acepta `yyyy-MM-dd` y `dd/MM/yyyy` |
| ordenes | quantity | int | No | > 0 |
| ordenes | unit_price | decimal(12,2) | No | > 0, coma decimal normalizada |
| ordenes | status | string | No | PENDING / DELIVERED / CANCELLED |
| ordenes | promotion_code | string | Sí | Nueva en lote_02 (contrato v2) |
| ordenes | event_ts | timestamp | No | `last_updated_at` o fecha de corte del lote |
| clientes | email | string | **Sí** | 18 nulos aceptados (`email_disponible = false`) |
| pagos | monto | decimal(12,2) | No | > 0 |
| pagos | estado | string | No | APPROVED / DECLINED |
| devoluciones | cantidad_devuelta | int | No | > 0; acumulado ≤ cantidad vendida |
| inventario | stock | int | No | ≥ 0 |

## 3. Hallazgos del perfilado (datos reales del ZIP)

| Fuente | Hallazgo | Cantidad |
|---|---|---|
| ordenes lote_01 | Duplicados físicos exactos | 6 |
| | Fecha `dd/MM/yyyy` (no ambigua: 2.º bloque siempre ≤ 12) | 450 |
| | `fecha_desconocida` | 49 |
| | Precio con coma decimal / `sin_precio` | 94 / 44 |
| | Cantidad 0 / negativa (-2) | 56 / 36 |
| | Estado con espacios o minúsculas (`' delivered '`) | 1.976 |
| | Cliente `C99999` / producto `P9999` inexistentes | 60 / 39 |
| ordenes lote_02 | Actualizaciones / altas / anomalías | 51 / 100 / 2 |
| | Campo fuera de contrato (`unknown_field`) y fila sin campos obligatorios | 1 / 2 |
| clientes | Duplicados exactos / emails nulos / ciudades sin normalizar | 2 / 18 / 16 |
| pagos | Importe nulo / orden `O999999` / pagos DECLINED | 39 / 30 / 1.529 |
| | Pagos por orden: 1 a 6 (reintentos) | — |
| devoluciones | Orden `O999999` / órdenes con varias devoluciones | 3 / 6 |
| inventario | Stock negativo / reservado > stock | 4 / 26 |
| facturas | Clientes que coinciden con el de la orden referenciada | **0 de 300** |

## 4. Matriz fuente → regla → destino

| Fuente | Regla (`reason_code`) | Tipo | Destino si falla |
|---|---|---|---|
| ordenes | `ORD_CAMPOS_FALTANTES` | Sintáctica / esquema | cuarentena |
| ordenes | `ORD_FECHA_INVALIDA`, `ORD_FECHA_FUERA_RANGO` | Sintáctica / negocio | cuarentena |
| ordenes | `ORD_CANTIDAD_INVALIDA`, `ORD_CANTIDAD_NEGATIVA`, `ORD_CANTIDAD_CERO` | Sintáctica / negocio | cuarentena |
| ordenes | `ORD_PRECIO_INVALIDO`, `ORD_PRECIO_NO_POSITIVO` | Sintáctica / negocio | cuarentena |
| ordenes | `ORD_ESTADO_INVALIDO`, `ORD_MONEDA_NO_SOPORTADA` | Dominio | cuarentena |
| ordenes | `ORD_CLIENTE_HUERFANO`, `ORD_PRODUCTO_HUERFANO` | Referencial | cuarentena |
| ordenes | `DUP_EXACTO`, `DUP_CLAVE_CONFLICTO` | Duplicidad (dentro del lote) | cuarentena (categoría DUPLICADO) |
| ordenes | Evento con `event_ts` ≤ al vigente | Precedencia | no se aplica (`IGNORADO_TARDIO` en bitácora) |
| clientes | `CLI_ID_INVALIDO`, `CLI_FECHA_ALTA_INVALIDA`, `CLI_CIUDAD_FALTANTE` | Sintáctica | cuarentena |
| productos | `PRO_ID_INVALIDO`, `PRO_PRECIO_INVALIDO`, `PRO_COSTO_INVALIDO` | Sintáctica / negocio | cuarentena |
| inventario | `INV_STOCK_NEGATIVO`, `INV_PRODUCTO_INEXISTENTE`, `INV_BODEGA_DESCONOCIDA`… | Negocio / referencial | cuarentena |
| pagos | `PAG_IMPORTE_NULO`, `PAG_ORDEN_INEXISTENTE`, `PAG_ORDEN_EN_CUARENTENA`… | Sintáctica / referencial | cuarentena |
| devoluciones | `DEV_EXCEDE_CANTIDAD`, `DEV_FECHA_INCOHERENTE`, `DEV_ORDEN_INEXISTENTE`… | Negocio / referencial | cuarentena |
| facturas | `FAC_IMPORTE_INVALIDO`, `FAC_FECHA_INVALIDA`, `FAC_ESTADO_INVALIDO` | Sintáctica | cuarentena |

El catálogo completo, con *problema → acción → resultado esperado*, se muestra en cada notebook de Silver (`catalogo_reglas`).

## 5. Políticas

| Tema | Política |
|---|---|
| Fechas heterogéneas | Se aceptan `yyyy-MM-dd` y `dd/MM/yyyy`; cualquier otro texto va a cuarentena (no se adivina) |
| Coma decimal | Se convierte a punto solo si no hay punto en el valor |
| Nulos | Campo obligatorio nulo → cuarentena. Email nulo → se acepta con bandera |
| Duplicados | Exactos: se conserva 1 y el resto va a cuarentena como DUPLICADO. Misma clave con distinto contenido: gana el `event_ts` mayor, desempate determinista por huella |
| Huérfanos | Cuarentena, diferenciando “no existe en origen” de “existe pero está en cuarentena” |
| Eliminación | Ninguna fila se elimina en silencio: toda fila de origen termina en Silver o en cuarentena |
| Cantidad negativa en órdenes | Cuarentena: podría ser una devolución pero no referencia la venta original |
| Factura de proveedor | Tabla propia; no participa en métricas de ventas |
| Devolución sobre orden no entregada | Se acepta en Silver; Gold solo la descuenta si la orden está entregada |

## 6. Conciliación y tolerancia

* **Conteos:** `N_origen = N_aceptados + N_rechazados + N_duplicados`, por fuente y por lote (unidad: fila del archivo).
  Las categorías son excluyentes porque una fila se evalúa primero contra las reglas (rechazado) y solo las válidas pasan a la deduplicación.
* **Montos:** Silver y Gold deben coincidir con **diferencia absoluta ≤ 0,01 USD**. Los importes se almacenan como
  `DECIMAL(…,2)`, por lo que la diferencia esperada es exactamente 0; el centavo de margen cubre redondeos si un tercero
  recalcula con punto flotante (Power BI, Excel).
