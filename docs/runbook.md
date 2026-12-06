# Runbook

Qué hacer cuando el pipeline falla. Cada entrada viene de un incidente real.

---

## Diagnóstico general

Antes de tocar nada, los tres comandos que dicen en qué estado quedó todo.

```sql
-- ¿Qué corridas hay y cómo terminaron?
SELECT run_id, pipeline, status, started_at, ended_at, rows_written, rows_quarantined
FROM nyc_taxi.bronze._pipeline_runs
ORDER BY started_at DESC LIMIT 10;
```

```sql
-- ¿La tabla está íntegra?
SELECT _file_name, COUNT(*) FROM nyc_taxi.bronze.trips GROUP BY 1 ORDER BY 1;
```

```python
# ¿Hay streams vivos y qué están haciendo?
for q in spark.streams.active:
    print(q.name, q.id, q.status, q.exception())
```

### Detector de corridas zombi

Una corrida que murió de golpe (OOM, cluster caído) deja su fila en `running`
para siempre. No hay alerta que la detecte sola:

```sql
SELECT * FROM nyc_taxi.bronze._pipeline_runs
WHERE status = 'running'
  AND started_at < current_timestamp() - INTERVAL 2 HOURS;
```

---

## INC-001 — Archivo corrupto en el landing

**Síntoma**

```
org.apache.spark.SparkException: [FAILED_READ_FILE.NO_HINT]
Error while reading file .../yellow_tripdata_YYYY-MM.parquet
```

**Causa**

Un archivo con extensión `.parquet` que no es Parquet. Spark confía en
`cloudFiles.format`, no en la extensión: lee el footer, no lo encuentra, falla.

**Impacto**

La tabla queda íntegra — Delta commitea por micro-batch y el batch que contenía
el archivo malo nunca se commiteó. No hay escritura parcial.

Pero el pipeline **queda bloqueado**: Auto Loader encoló el archivo en el
checkpoint y lo reintenta en cada corrida, aunque el archivo ya no exista.

**Recuperación**

```python
# 1. Sacar el archivo del directorio vigilado (mover, no borrar)
dbutils.fs.mv(
    "/Volumes/nyc_taxi/bronze/landing/trips/<archivo>.parquet",
    "/Volumes/nyc_taxi/bronze/landing/_rejected/<archivo>.parquet",
)
```

```python
# 2. Si el checkpoint ya lo encoló, poner un parquet válido y vacío
#    en esa ruta. El stream lo lee, procesa 0 filas, commitea y avanza.
import pandas as pd

cols = [c for c in spark.table("nyc_taxi.bronze.trips").columns if not c.startswith("_")]
vacio = spark.table("nyc_taxi.bronze.trips").select(*cols).limit(0).toPandas()
vacio.to_parquet("/Volumes/nyc_taxi/bronze/landing/trips/<archivo>.parquet")
```

```sql
-- 3. Verificar
SELECT _file_name, COUNT(*) FROM nyc_taxi.bronze.trips GROUP BY 1 ORDER BY 1;
```

**Opción nuclear** (si lo anterior falla): borrar la tabla **y** el checkpoint,
nunca uno solo, y recargar.

```sql
DROP TABLE nyc_taxi.bronze.trips;
```
```python
dbutils.fs.rm("/Volumes/nyc_taxi/bronze/_checkpoints/trips/", True)
```

**Prevención implementada**

`validate_landing()` lee el footer de cada parquet antes de ingerir y mueve los
ilegibles a `_rejected`.

**Limitación conocida:** validar dentro del directorio vigilado llega tarde si
Auto Loader ya escaneó. La solución correcta es staging + promoción (ver
`tech-debt.md`).

---

## INC-002 — Cambio de tipo en el origen (fallo silencioso)

**Síntoma**

Ninguno en el pipeline. Los dos jobs reportaron `success`, sin alertas.
El reporte de ingresos bajó mientras el conteo de viajes subía, y lo detectó
una persona, no el sistema.

**Causa**

El exportador del origen empezó a mandar `total_amount` como string con formato
de moneda (`"$1,234.56"`). Auto Loader tenía el tipo inferido como `double`:
el valor no encajó, quedó `NULL`, y el original se preservó en `_rescued_data`.

Esas filas pasaron Silver porque **ninguna regla revisaba montos nulos**.

**Cadena del defecto**

```
Archivo   →  manda string              el origen cambió
Bronze    →  degrada a NULL,           hizo su trabajo: conservó el valor
             guarda en _rescued_data
Silver    →  pasa la fila sin marcar   ← el defecto está aquí
Gold      →  suma ignorando NULLs      síntoma visible
```

El defecto no está en Bronze: Bronze preservó el dato. Está en la regla que
faltaba en Silver.

**Recuperación**

```sql
-- 1. Previsualizar SIEMPRE antes de un UPDATE masivo
SELECT total_amount AS actual, _rescued_data,
       CAST(REGEXP_REPLACE(GET_JSON_OBJECT(_rescued_data, '$.total_amount'), '[$,]', '') AS DOUBLE) AS reparado
FROM nyc_taxi.silver.trips
WHERE total_amount IS NULL AND _rescued_data IS NOT NULL
LIMIT 10;
```

```sql
-- 2. Reparar el valor Y todo lo derivado de él
UPDATE nyc_taxi.silver.trips
SET total_amount = CAST(REGEXP_REPLACE(GET_JSON_OBJECT(_rescued_data, '$.total_amount'), '[$,]', '') AS DOUBLE),
    is_reversal  = CAST(REGEXP_REPLACE(GET_JSON_OBJECT(_rescued_data, '$.total_amount'), '[$,]', '') AS DOUBLE) < 0
WHERE total_amount IS NULL AND _rescued_data IS NOT NULL;
```

> `is_reversal` se calculó como `total_amount < 0`, y con NULL dio **NULL**, no
> `false`. Reparar solo el monto deja la bandera corrupta. **Un valor malo
> contamina todo lo derivado de él.**

```sql
-- 3. Reconstruir Gold
```

**Prevención implementada**

- Regla `monto_nulo` en `add_rejection_reason`: atrapa **cualquier** causa de
  monto nulo, no solo el `$`.
- Alerta en nivel ERROR cuando `_rescued_data` no está vacío: siempre significa
  que el origen cambió.

**Pendiente**

Si el cambio es permanente, la solución correcta es que Bronze guarde la columna
como string (`cloudFiles.schemaHints`) y Silver la convierta. Requiere migración
de tipo sobre 14.6M filas: ver `tech-debt.md`.

---

## INC-003 — El stream no termina (compute serverless)

**Síntoma**

Último log `"Escribiendo a ..."`, sin logs posteriores. El statement del
`writeStream` aparece completado en segundos con 0 filas, pero la celda sigue
corriendo indefinidamente. Fila en `running` en la auditoría.

**Causa**

Compute **serverless** con `trigger(availableNow=True)` + `toTable()`:
el query procesa su trabajo pero la terminación no se señala, así que
`awaitTermination()` nunca regresa. No reproducible en cluster clásico.

**Acción**

Correr este pipeline en **cluster clásico**, no serverless.

**Mitigación implementada**

Loop con timeout en vez de `awaitTermination()` sin límite:

```python
limite = time.time() + 600
while query.isActive and time.time() < limite:
    time.sleep(5)
if query.isActive:
    query.stop()

exc = query.exception()
if exc is not None:
    raise exc
```

> Las últimas tres líneas no son opcionales. El loop **no relanza** la excepción
> del stream — `awaitTermination()` sí lo hacía. Sin ellas, un fallo del stream
> se pierde y el pipeline reporta éxito con la tabla incompleta.
>
> **Toda mitigación puede introducir un problema nuevo.** Hay que revisar qué se
> perdió al arreglar.

**Defensa en profundidad**

Nunca dependas de una sola capa para acotar el tiempo de ejecución:

```
Código      timeout en el loop
Job         timeout_seconds en databricks.yml
Alerta      notificación por duración excesiva
Auditoría   fila en 'running' detectable por query
```

---

## Si los datos se ven mal pero nada falló

Es el caso más peligroso: el pipeline no truena, **miente**.

1. ¿Hay `_rescued_data` no vacío? → el origen cambió de esquema o de tipo
2. ¿Hay nulos en columnas críticas? → falta una regla de validación
3. ¿La tasa de cuarentena cambió? → compara contra corridas anteriores
4. ¿Los conteos por archivo cuadran con lo esperado?

> Tu definición de éxito es "no se lanzó excepción", no "los datos están bien".
> El pipeline contesta exactamente lo que le preguntas. Si nunca le preguntaste,
> no te va a avisar.
