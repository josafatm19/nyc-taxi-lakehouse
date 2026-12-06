# NYC Taxi Lakehouse

Pipeline analítico sobre datos públicos de viajes de taxi en Nueva York,
construido en Databricks con arquitectura medallion.

## Problema

Una flotilla de taxis necesita decidir dónde posicionar vehículos, cómo ajustar
turnos y dónde está perdiendo dinero. Este pipeline transforma el histórico
público de TLC en un modelo dimensional que responde seis preguntas operativas.

## Preguntas que responde

| # | Pregunta | Métrica | Mart |
|---|----------|---------|------|
| 1 | ¿Dónde y cuándo se concentra la demanda? | conteo de viajes | `mart_demanda_zona_hora` |
| 2 | ¿Dónde los viajes son más lentos de lo esperado? | duración / distancia | `mart_rutas` |
| 3 | ¿Qué rutas generan más ingreso por viaje? | `total_amount` promedio | `mart_rutas` |
| 4 | ¿Cómo varía la propina por método de pago y zona? | `tip_amount / fare_amount` | `mart_propinas` |
| 5 | ¿Qué viajes no pagan el tiempo invertido? | `total_amount / duración` | `mart_demanda_zona_hora` |
| 6 | ¿En qué zonas se desbalancea la flotilla? | salidas / llegadas | `mart_balance_zona` |

## Arquitectura

```
Volume landing/trips/*.parquet
        │  Auto Loader (cloudFiles, availableNow, checkpoint)
        ▼
  bronze.trips              crudo + trazabilidad de ingesta
        │  readStream + foreachBatch
        ├──────────────────────────────▶  quarantine.trips
        ▼                                 (registros imposibles, con motivo)
  silver.trips              limpio, tipado, con surrogate key y banderas
        │  agregar, luego unir contra dim_zone (broadcast)
        ▼
  gold.mart_*               cuatro marts, uno por grain de consumo
```

Decisiones de diseño en [`docs/adr/`](docs/adr/).

## Hallazgos del dominio

El perfilado y los marts expusieron varias cosas que condicionan cómo se leen
los resultados:

- **29% de los viajes no traen método de pago** (`payment_type = 0`), con cinco
  columnas nulas. Su distribución de distancias es idéntica al resto: son viajes
  reales con metadata faltante, no basura. El fenómeno creció de 11.6% en 2024 a
  ~29% en 2026.
- **Las propinas en efectivo no se registran.** Sus ceros significan "no
  capturado", no "no dejó propina". Comparar propinas entre métodos de pago
  produce una conclusión falsa.
- **Los montos negativos son reversas contables**, concentradas en un vendor.
  Se marcan con `is_reversal` y se excluyen de las métricas de ingreso.
- **Newark y LaGuardia salen con ratio de balance de 4-7%**: llegan muchos más
  taxis de los que salen. Es la regulación — un taxi amarillo de NYC puede dejar
  pasajeros en Nueva Jersey pero no puede recogerlos ahí. El modelo reprodujo
  una restricción legal que nadie programó.

## Limitaciones conocidas

- Sin identificador de vehículo: el recorrido vacío (deadheading) no se puede
  medir directamente. La pregunta 6 usa el desbalance de zona como proxy.
- Granularidad de zona (265 zonas), no de calle.
- Los archivos llegan al landing por un proceso externo al pipeline.

Ver [`docs/adr/001-source-selection.md`](docs/adr/001-source-selection.md).

## Estructura

```
configs/      configuración por ambiente
docs/         arquitectura, ADRs, runbook, deuda técnica
notebooks/    exploración y entrypoints de ejecución
src/          la lógica del pipeline
tests/        unitarios, corren sin cluster
```

## Quick start

### Correr el pipeline (Databricks)

1. Crear los esquemas y el Volume:

```sql
CREATE CATALOG IF NOT EXISTS nyc_taxi;
CREATE SCHEMA  IF NOT EXISTS nyc_taxi.bronze;
CREATE SCHEMA  IF NOT EXISTS nyc_taxi.silver;
CREATE SCHEMA  IF NOT EXISTS nyc_taxi.gold;
CREATE SCHEMA  IF NOT EXISTS nyc_taxi.quarantine;
CREATE VOLUME  IF NOT EXISTS nyc_taxi.bronze.landing;
```

2. Dejar los archivos de TLC en el Volume:

```
/Volumes/nyc_taxi/bronze/landing/trips/yellow_tripdata_YYYY-MM.parquet
/Volumes/nyc_taxi/bronze/landing/reference/taxi_zone_lookup.csv
```

Fuente: [TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

3. Ajustar `CONFIG_PATH` en cada script a la ruta del repo en el workspace.

4. Ejecutar los notebooks en orden: `run_bronze` → `run_silver` → `run_gold`.

**Requiere cluster clásico.** En compute serverless, `availableNow` no señala la
terminación del stream y el job se cuelga (ver `docs/runbook.md`).

### Correr los tests (local)

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install pyspark pytest
python -m pytest tests/ -v
```

Los tests no tocan Databricks: prueban funciones puras con Spark local.

## Operación

- Cada corrida se registra en `nyc_taxi.bronze._pipeline_runs` con estado,
  duración, filas escritas y filas en cuarentena.
- Una fila en `running` con `ended_at` nulo y varias horas de antigüedad es una
  corrida que murió sin cerrar.
- Incidentes conocidos y su recuperación: [`docs/runbook.md`](docs/runbook.md).

## Qué cambiaría a 100x escala

- **Landing**: archivar los procesados fuera del directorio vigilado. El listado
  de Auto Loader es O(n) y se degrada con cientos de miles de archivos.
- **Ingesta**: pasar de directory listing a file notification mode (Event Grid).
- **Validación**: mover al borde con staging y promoción, en vez de validar
  dentro del directorio que Auto Loader ya está observando.
- **Silver**: evaluar MERGE por `trip_sk` si el reprocesamiento deja de ser raro.
- **Gold**: los marts se reconstruyen completos; a partir de ~100M filas
  conviene incremental por fecha.
