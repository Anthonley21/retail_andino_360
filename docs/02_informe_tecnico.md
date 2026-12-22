# Informe técnico · Retail Andino 360

**Taller integrador de Databricks · Docente: Ing. Paul Díaz**
**Integrantes:** _(completar)_ · **Fecha:** _(completar)_

> Borrador con los resultados obtenidos al ejecutar el pipeline sobre el paquete de datos del taller.
> Antes de entregarlo: verifica las cifras contra tu propia ejecución (`07_validaciones` y `control.ctl_cargas`),
> pega las capturas del Job y del dashboard donde se indica y ajusta la redacción al estilo del grupo.

---

## 1. Problema y alcance

Retail Andino 360 recibe datos de pedidos, clientes, productos, inventario, pagos, devoluciones y facturas
de proveedor en CSV, JSON Lines y Parquet. Los datos tienen formatos mezclados, duplicados, referencias huérfanas
y cambios incrementales. El objetivo es un pipeline reproducible que conserve el dato original, explique cada anomalía
y publique indicadores verificables de ventas, pagos, devoluciones e inventario.

**Fuera de alcance:** tipo de cambio (todo llega en USD), conciliación factura-proveedor contra compras (no hay
fuente de compras) y procesamiento en streaming.

## 2. Arquitectura

Ver diagrama en `docs/01_arquitectura_y_contratos.md §1`.

* **Bronze:** copia fiel del origen, todo como texto, con `_source_file`, `_batch_id`, `_ingest_ts`, `_ingest_run_id`.
  JSON se guarda además completo en `_raw_record` y los campos fuera de contrato se listan en `_unknown_fields`.
  Solo `append`; un archivo ya ingerido para un lote se omite y queda registrado.
* **Silver:** tipado, normalización y reglas de calidad. Cada fila de origen termina en Silver o en `silver.cuarentena`
  con `reason_code`, todos los motivos (`motivos`) y el registro original en JSON.
* **Gold:** modelo estrella (3 dimensiones, 4 hechos) recalculado desde Silver.
* **Control:** bitácoras `ctl_ingestas`, `ctl_cargas` y `ctl_pruebas`.

_[Captura: Catalog Explorer con los esquemas bronze, silver, gold y control]_

## 3. Reglas de negocio y decisiones

### 3.1 Identidad y precedencia de pedidos
* Un pedido se identifica por `order_id` (cada orden tiene un solo producto en el origen).
* Prevalece el evento con mayor `event_ts`: `last_updated_at` en el lote_02; la fecha de corte del lote (`2026-12-01`) en el lote_01, que no trae marca de tiempo.
* Un evento con `event_ts` menor o igual al vigente y contenido distinto **no se aplica** (actualización tardía) y se cuenta como `IGNORADO_TARDIO`.
* El `MERGE` actualiza solo si el evento es más nuevo **y** cambió la huella de negocio (`_row_hash`).

### 3.2 Decisiones discutibles (y por qué)

| Caso | Decisión | Justificación |
|---|---|---|
| Cantidad `-2` en órdenes | Cuarentena | Podría ser una devolución, pero no referencia la venta original; las devoluciones tienen su propio archivo |
| Cantidad `0` | Cuarentena | No representa una venta; incluso en órdenes canceladas no aporta información |
| `sin_precio` | Cuarentena, sin imputar precio de catálogo | El 99 % de los precios coincide con el catálogo, pero imputar ocultaría el problema de origen |
| Email nulo | Se acepta con bandera | El email no es necesario para vender; rechazar al cliente dejaría sus órdenes huérfanas |
| Pago `DECLINED` | Se acepta | Es un estado válido; se necesita para la tasa de rechazo de pagos |
| Pago de una orden en cuarentena | Cuarentena `PAG_ORDEN_EN_CUARENTENA` | Se distingue de la orden inexistente; Silver de pagos se recalcula, así que se acepta solo si la orden se corrige |
| Devolución anterior a la fecha de la orden | Cuarentena `DEV_FECHA_INCOHERENTE` | **Caso sin resolución determinista:** no se sabe cuál de las dos fechas está mal. Afecta a 108 de 220 devoluciones |
| Devolución que supera lo vendido | Cuarentena solo de la que rompe el acumulado | Se respetan las devoluciones parciales anteriores |
| Devolución sobre orden no entregada | Aceptada en Silver; Gold no la descuenta | El estado de la orden puede cambiar después; Gold aplica la regla con el estado vigente |
| Stock negativo | Cuarentena (no se corrige a 0) | Corregirlo ocultaría un error de origen |
| Reservado > stock | Se acepta con `sobre_reservado` | Es un estado de negocio real |
| Factura de proveedor | Tabla propia, fuera de las métricas de venta | 0 de 300 facturas coinciden en cliente o monto con la orden que referencian |

### 3.3 Definición de métricas

| Métrica | Definición |
|---|---|
| Pedido registrado | Orden aceptada en Silver, cualquier estado |
| Venta bruta | Σ `quantity × unit_price` de órdenes `DELIVERED` |
| Pedido pagado | Al menos un pago `APPROVED` |
| Monto cobrado | Σ pagos `APPROVED` |
| Devolución aplicable | Devolución aceptada de una orden entregada, valorada al precio de venta |
| Venta neta | Venta bruta − devoluciones aplicables |
| Tasa de rechazo de pagos | Pagos `DECLINED` / pagos totales |
| Cobertura de calidad | Aceptados / origen, por fuente y lote |

## 4. Resultados

### 4.1 Conciliación de conteos (`N_origen = aceptados + rechazados + duplicados`)

| Fuente / lote | Origen | Aceptados | Rechazados | Duplicados | Cuadra |
|---|---|---|---|---|---|
| órdenes / lote_01 | 5.006 | 4.716 | 284 | 6 | ✔ |
| órdenes / lote_02 | 153 | 146 | 7 | 0 | ✔ |
| clientes | 502 | 500 | 0 | 2 | ✔ |
| productos | 80 | 80 | 0 | 0 | ✔ |
| inventario | 240 | 236 | 4 | 0 | ✔ |
| pagos | 4.600 | 4.267 | 333 | 0 | ✔ |
| devoluciones | 220 | 79 | 141 | 0 | ✔ |
| facturas_proveedor | 300 | 300 | 0 | 0 | ✔ |

### 4.2 Principales motivos de rechazo

| Fuente | Motivo | Filas |
|---|---|---|
| órdenes lote_01 | `ORD_CLIENTE_HUERFANO` (C99999) | 60 |
| | `ORD_CANTIDAD_CERO` | 56 |
| | `ORD_FECHA_INVALIDA` | 49 |
| | `ORD_PRECIO_INVALIDO` | 44 |
| | `ORD_PRODUCTO_HUERFANO` (P9999) | 39 |
| | `ORD_CANTIDAD_NEGATIVA` | 36 |
| | `DUP_EXACTO` | 6 |
| órdenes lote_02 | `ORD_CAMPOS_FALTANTES` (cambio de esquema) | 2 |
| | `ORD_CLIENTE_HUERFANO` / fecha / precio / cantidad 0 | 2 / 1 / 1 / 1 |
| pagos | `PAG_ORDEN_EN_CUARENTENA` / `PAG_IMPORTE_NULO` / `PAG_ORDEN_INEXISTENTE` | 264 / 39 / 30 |
| devoluciones | `DEV_FECHA_INCOHERENTE` / `DEV_EXCEDE_CANTIDAD` / `DEV_ORDEN_EN_CUARENTENA` / `DEV_ORDEN_INEXISTENTE` | 108 / 19 / 11 / 3 |
| inventario | `INV_STOCK_NEGATIVO` | 4 |
| clientes | `DUP_EXACTO` | 2 |

### 4.3 Carga incremental e idempotencia

| Ejecución | Antes | Insertados | Actualizados | Sin cambio | Ignorados tardíos | Después |
|---|---|---|---|---|---|---|
| lote_01 | 0 | 4.716 | 0 | 0 | 0 | 4.716 |
| lote_02 | 4.716 | 98 | 48 | 0 | 0 | 4.814 |
| lote_02 (repetido) | 4.814 | **0** | **0** | 146 | 0 | 4.814 |
| lote_01 (reproceso opcional) | 4.814 | **0** | **0** | 4.668 | 48 | 4.814 |

De las 51 actualizaciones del lote_02, 48 se aplicaron y 3 fueron a cuarentena (`O000202` fecha inválida, `O000226`
precio inválido, `O000249` cliente huérfano);
en esos casos se mantiene la versión anterior válida. Al repetir el lote_02, Bronze registra la ingesta como `OMITIDO`
y el `MERGE` no modifica ninguna fila. El reproceso del lote_01 demuestra la regla de precedencia: los 48 pedidos
actualizados por el lote_02 no vuelven a su estado anterior.

_[Captura: historial de ejecuciones del Job con las 3 corridas]_

### 4.4 Esquema variable
* `last_updated_at` y `promotion_code` estaban previstas en el contrato v2 y se cargaron (48 órdenes con promoción en Silver).
* `unknown_field` (fila `O005102`) se preservó en `_raw_record` y `_unknown_fields`; la fila fue a cuarentena por campos faltantes.
* La fila `O005101` (`quantity = "dos"`, sin producto ni fecha) fue a cuarentena con `reason_code = ORD_CAMPOS_FALTANTES`; en `motivos` quedan también `ORD_CANTIDAD_INVALIDA` y `ORD_MONEDA_NO_SOPORTADA`.

### 4.5 Conciliación monetaria Silver vs Gold (tolerancia 0,01 USD)

| Métrica | Silver | Gold | Diferencia |
|---|---|---|---|
| Monto registrado | 2.402.366,79 | 2.402.366,79 | 0,00 |
| Venta bruta (entregadas) | 1.448.516,35 | 1.448.516,35 | 0,00 |
| Monto cobrado (pagos aprobados) | 1.727.875,62 | 1.727.875,62 | 0,00 |
| Devoluciones aplicables | 12.049,23 | 12.049,23 | 0,00 |
| Venta neta | — | 1.436.467,12 | = bruta − devoluciones |

### 4.6 KPIs publicados

| KPI | Valor |
|---|---|
| Pedidos registrados | 4.814 |
| Pedidos entregados | 2.905 |
| Pedidos pagados | 2.156 |
| Venta bruta | 1.448.516,35 USD |
| Devoluciones aplicables | 12.049,23 USD |
| Venta neta | 1.436.467,12 USD |
| Tasa de rechazo de pagos | 33,18 % |

**Hallazgo:** el monto cobrado (1,73 M) supera la venta bruta (1,45 M), y los importes de pago no coinciden con el total
de su orden. Por eso “pagado” se define como *tiene al menos un pago aprobado*, y no se concilia pago contra venta a nivel
de monto. Se documenta como limitación de los datos sintéticos.

_[Captura: dashboard con KPIs, filtros y tabla de advertencia de cobertura]_

## 5. Orquestación y monitoreo

Job `retail_andino_360_etl` con 7 tareas dependientes y parámetro `batch_id`. Reintentos: 2 en Bronze (lectura de
archivos), 1 en las demás y 0 en validaciones (una prueba fallida no se debe reintentar, se debe revisar).
`07_validaciones` lanza una excepción si alguna prueba falla, así que la corrida queda en rojo; el detalle queda en
`control.ctl_pruebas`.

**Recuperación ante errores:** todas las tareas son idempotentes, así que se puede usar *Repair run* desde la tarea
que falló sin duplicar datos.

_[Captura: grafo del Job y detalle de una ejecución]_

## 6. Pruebas

`07_validaciones` ejecuta 46 pruebas: conciliación de conteos y montos, idempotencia, integridad referencial,
unicidad de claves y los tres escenarios pedidos (conversión de fecha, clave huérfana y esquema cambiado).

## 7. Traza de un pedido (O000200)

| Capa | Lo que se ve |
|---|---|
| Bronze lote_01 | `ordenes_lote_01.csv`, estado `CANCELLED`, sin promoción |
| Bronze lote_02 | `ordenes_cambios_lote_02.jsonl`, estado `DELIVERED`, `promotion_code = FINDE`, `last_updated_at = 2026-12-02T11:00Z` |
| Silver | Una sola fila, versión del lote_02 (`event_ts` mayor), `monto_linea = 181,09` |
| Pagos | `PAY002091`, APPROVED, 662,22 |
| Gold | `venta_bruta = 181,09`, `esta_pagado = true`, `venta_neta = 181,09` |

## 8. Limitaciones y supuestos

* **Supuestos del grupo:** mapeo de bodegas (UIO = Quito, GYE = Guayaquil, CUE = Cuenca); fechas `dd/MM/yyyy` (verificado: no hay ambigüedad);
  la ciudad de una venta es la del cliente (las órdenes no traen ciudad).
* **Free Edition:** cómputo serverless (sin `.cache()`), cuota de cómputo y dashboard AI/BI en lugar de Power BI.
* **Sin resolución determinista:** devoluciones con fecha anterior a la orden, cantidades negativas en órdenes y pagos que no cuadran con su orden.
* **Datos sintéticos:** las reglas se diseñaron sobre el paquete del taller; los umbrales (como `FECHA_MIN_NEGOCIO`) son supuestos del grupo.
