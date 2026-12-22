# Retail Andino 360 · ETL Medallion en Databricks

Taller integrador de Databricks: pipeline Bronze → Silver → Gold con cuarentena, carga incremental
idempotente, orquestación con Lakeflow Jobs y un dashboard con advertencia de calidad.

## Estructura

```
retail_andino_360/
├── notebooks/
│   ├── 00_config.py                 parámetros, contratos y utilidades (se carga con %run)
│   ├── 01_setup.py                  catálogo, esquemas, Volume, copia de datos, Parquet y control
│   ├── 02_bronze.py                 ingesta CSV/JSONL/Parquet con metadatos      [batch_id]
│   ├── 03_silver_maestros.py        clientes, productos, inventario
│   ├── 04_silver_ordenes.py         validación + MERGE incremental              [batch_id]
│   ├── 05_silver_transacciones.py   pagos, devoluciones, facturas de proveedor
│   ├── 06_gold.py                   dimensiones, hechos y KPIs
│   └── 07_validaciones.py           pruebas automáticas + traza de un pedido   [pedido_traza]
├── job/retail_andino_360_job.json   definición del Job (7 tareas dependientes)
├── dashboard/dashboard_queries.sql  datasets del dashboard AI/BI
├── datos/                           archivos de origen del docente (01_setup los copia al Volume)
│   ├── entrada_csv/  entrada_json/  entrada_parquet_fuente/  incremental/
└── docs/
    ├── 01_arquitectura_y_contratos.md   arquitectura, diccionario, matriz de reglas, políticas
    └── 02_informe_tecnico.md            borrador del informe (≤10 páginas) con resultados
```

El enunciado pide *"tres notebooks o más: Bronze, Silver, Gold; archivo de configuración; consultas de validación"*;
aquí cada fase tiene su propio notebook. Están en **formato fuente de Databricks** (`.py` con `# Databricks notebook source`):
al importarlos se abren como notebooks normales, con celdas y markdown.

## Cómo ejecutarlo

### Opción A · Desde GitHub (recomendada)

1. Sube esta carpeta a un repositorio **privado** de GitHub llamado `retail_andino_360` (los datos son material del curso).
2. En Databricks: *Settings → Linked accounts → Git integration* → GitHub → **Link Git account** y autoriza la app de Databricks.
3. *Workspace → Users → tu correo → Create → Git folder* → pega la URL del repositorio → **Create Git folder**.
   Se clonan todas las carpetas tal cual (`notebooks/`, `datos/`, `docs/`…).
4. Abre `notebooks/01_setup` y pulsa **Run all**: crea el catálogo `taller_etl_databricks`, los esquemas, el Volume
   y copia los archivos de `datos/` al Volume. No hay que subir nada a mano.

### Opción B · Importando a mano

1. En *Catalog* crea el catálogo `taller_etl_databricks`, el esquema `bronze` y el Volume `taller_retail`,
   y sube los archivos de `datos/` conservando las subcarpetas.
2. Importa los 8 `.py` de `notebooks/` en una misma carpeta del Workspace (por el `%run ./00_config`).

### Después (ambas opciones)

3. **Catálogo:** para usar otro nombre de catálogo, cambia `CATALOGO` en `00_config`.
4. **Crear el Job** (*Jobs & Pipelines → Create job*):
   * Agrega 7 tareas tipo *Notebook* en este orden, cada una dependiente de la anterior:
     `01_setup → 02_bronze → 03_silver_maestros → 04_silver_ordenes → 05_silver_transacciones → 06_gold → 07_validaciones`.
   * En *Job parameters* agrega `batch_id` con valor por defecto `lote_01`.
   * Reintentos: 1–2 por tarea (ver `job/retail_andino_360_job.json`); `07_validaciones` sin reintentos (si una prueba falla, reintentar no la arregla).
   * Alternativa: crear el Job con la CLI usando el JSON (`databricks jobs create --json @job/retail_andino_360_job.json`),
     reemplazando antes `TU_CORREO` en las rutas.
5. **Ejecutar la demostración** (*Run now with different parameters*):
   1. `batch_id = lote_01`
   2. `batch_id = lote_02`
   3. `batch_id = lote_02` otra vez → prueba de idempotencia (0 insertados, 0 actualizados)
6. **Dashboard:** *New → Dashboard*, crea un dataset por consulta de `dashboard/dashboard_queries.sql`
   y agrega filtros por `ciudad`, `categoria`, `channel` y `anio_mes` sobre `ds_ventas`.
   La tabla `ds_calidad` es la advertencia de cobertura.

También se puede correr notebook por notebook a mano: cambia el widget `batch_id` en `02_bronze` y `04_silver_ordenes`.

## Resultados esperados (después de lote_01 → lote_02 → lote_02)

| Fuente / lote | Origen | Aceptados | Rechazados | Duplicados |
|---|---|---|---|---|
| órdenes / lote_01 | 5.006 | 4.716 | 284 | 6 |
| órdenes / lote_02 | 153 | 146 | 7 | 0 |
| clientes | 502 | 500 | 0 | 2 |
| productos | 80 | 80 | 0 | 0 |
| inventario | 240 | 236 | 4 | 0 |
| pagos | 4.600 | 4.267 | 333 | 0 |
| devoluciones | 220 | 79 | 141 | 0 |
| facturas_proveedor | 300 | 300 | 0 | 0 |

MERGE del lote_02: **98 insertados, 48 actualizados**. Repetición del lote_02: **0 / 0 (146 sin cambio)**.
Silver = Gold en todos los importes (diferencia 0,00). `07_validaciones` ejecuta 46 pruebas.

## Tablas que se crean

Todo vive en el catálogo propio `taller_etl_databricks`, así no choca con otros proyectos del mismo workspace
que también usen esquemas `bronze`, `silver` y `gold`. Para cambiarlo, edita `CATALOGO` en `00_config`.

| Esquema | Tablas |
|---|---|
| `bronze` | ordenes, clientes, productos, inventario, pagos, devoluciones, facturas_proveedor |
| `silver` | las mismas, tipadas y validadas + `cuarentena` |
| `gold` | dim_cliente, dim_producto, dim_ciudad, fact_ventas, fact_pagos, fact_devoluciones, fact_inventario |
| `control` | ctl_ingestas, ctl_cargas, ctl_pruebas |

## Limitaciones de Free Edition

* Cómputo serverless: no se usa `.cache()` (no está soportado) y no hay clúster configurable.
* Si la conexión con Power BI no está disponible en tu edición, se usa el dashboard AI/BI de Databricks (lo permite el enunciado, §4).
* Free Edition tiene cuota de cómputo; el volumen del taller es pequeño, pero conviene no relanzar el Job sin necesidad.
