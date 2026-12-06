# Arquitectura

## Flujo de datos

```
Fuente externa (TLC)
        │  proceso de ingesta fuera de este pipeline
        ▼
/Volumes/nyc_taxi/bronze/landing/trips/*.parquet
        │
        │  validate_landing()  →  _rejected/   archivos ilegibles
        │  Auto Loader: cloudFiles, availableNow, checkpoint
        ▼
nyc_taxi.bronze.trips
        │  crudo, sin transformar
        │  + _source_file, _file_name, _file_mtime, _ingested_at, _run_id
        │
        │  readStream + foreachBatch
        ├─────────────────────────────▶  nyc_taxi.quarantine.trips
        ▼                                 (imposibles + rejection_reason)
nyc_taxi.silver.trips
        │  tipos normalizados, duración derivada, surrogate key
        │  banderas: has_payment_info, is_reversal, is_zero_distance
        │
        │  agregar → luego unir contra dim_zone (broadcast)
        ▼
nyc_taxi.gold.*
        ├── dim_zone                  265 zonas, borough → zona
        ├── mart_demanda_zona_hora    preguntas 1 y 5
        ├── mart_rutas                preguntas 2 y 3
        ├── mart_propinas             pregunta 4
        └── mart_balance_zona         pregunta 6 (despivoteado)
```

## Principios

**Bronze guarda lo que llegó.** Sin filtros, sin limpieza. Si el origen manda un
tipo distinto, Bronze lo preserva (en `_rescued_data` si hace falta). La
normalización es trabajo de Silver, siempre.

**Silver decide qué es verdad.** Ahí viven las reglas de calidad, y la
distinción entre lo imposible (cuarentena) y lo incompleto (bandera). Ver
ADR 002.

**Gold es una tabla por grain de consumo**, no una por pregunta. Dos preguntas
con el mismo grain comparten mart; de un grain fino se derivan los gruesos.

**Agregar antes de unir.** El join contra `dim_zone` ocurre sobre decenas de
miles de filas agregadas, no sobre los 14.6M de Silver.

## Idempotencia

| Capa | Mecanismo | Riesgo |
|---|---|---|
| Bronze | Checkpoint de Auto Loader | Si se pierde, reprocesa y duplica |
| Silver | Checkpoint + append | Mismo riesgo; ver TD-004 |
| Gold | `overwrite` completo | Ninguno: idempotente por construcción |

El checkpoint y su tabla son un par. Tocar uno sin el otro deja estado
inconsistente.

## Observabilidad

Cada corrida escribe en `nyc_taxi.bronze._pipeline_runs`:

- Fila en `running` al iniciar, actualizada al cerrar
- Una corrida que murió de golpe queda en `running` y es detectable
- Los logs y la tabla se correlacionan por `run_id`, que además está en cada
  fila de Bronze y Silver
