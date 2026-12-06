# ADR 001 — Selección de la fuente de datos

**Fecha:** 2026-10-19
**Estado:** Aceptada

## Contexto

El proyecto necesita una fuente pública con volumen real, datos sucios,
dimensión temporal y un dominio comprensible para modelar
dimensionalmente. Se evaluaron tres candidatas.

## Decisión

Se eligió NYC TLC Trip Record Data: ofrece 10 años de histórico mensual
(2016-2026) con granularidad de viaje individual, volumen suficiente para
forzar decisiones de particionado y optimización, y un dominio de logística
urbana que permite construir un modelo dimensional defendible.

## Alternativas consideradas

### NYC TLC Trip Record Data (elegida)

```
Volumen:      ~3 GB/mes en Parquet, 10 años de histórico
Granularidad: un viaje por fila — pickup, dropoff, distancia, tarifa, pasajeros
Suciedad:     alta — viajes de 0 segundos, tarifas negativas, timestamps invertidos
Temporal:     mensual, con histórico suficiente para backfills
Dominio:      logística urbana
```

**A favor:** volumen y suciedad realistas, con dimensiones naturales (zona,
tiempo, vendor, tipo de pago) que soportan un modelo dimensional directo:
una fact table de viajes con dimensiones de ubicación, tiempo y tarifa.

**En contra:** son archivos mensuales en una URL pública, no una API con
paginación, por lo que la ingesta incremental debe simularse procesando
mes por mes.

### Open Food Facts

```
Volumen:      ~4 GB, millones de productos
Granularidad: un producto por fila — ingredientes, nutrición, país, marca
Suciedad:     muy alta — colaborativo, campos libres, unidades mezcladas,
              nombres en múltiples idiomas, duplicados masivos
Temporal:     débil — hay fecha de modificación, no serie temporal real
Dominio:      productos de consumo, retail
```

**A favor:** la suciedad del dataset es excelente para practicar validación
y cuarentena. Expone una API real con paginación.

**En contra:** la dimensión temporal es débil, lo que limita la práctica de
particionado por fecha y SCD2 — dos objetivos centrales del proyecto.

### GDELT

```
Volumen:      alto, se actualiza cada 15 minutos
Granularidad: un evento geopolítico por fila
Suciedad:     media
Temporal:     excelente — actualización continua, ideal para ingesta incremental
Dominio:      noticias y eventos globales
```

**A favor:** la actualización continua permite ingesta incremental real sin
simulación.

**En contra:** el dominio requiere conocimiento especializado (taxonomías de
eventos tipo CAMEO), lo que dificulta justificar las decisiones del modelo
dimensional. Se reserva como candidata para el proyecto de streaming.

## Consecuencias

- El dataset no incluye identificador de vehículo ni de conductor, por lo
  que no es posible rastrear la secuencia de viajes de una misma unidad.
  La pregunta 6 (desbalance de flotilla) se responde con un proxy: la razón
  entre viajes que salen y viajes que llegan a cada zona, no con kilómetros
  vacíos reales.

- La ubicación se registra a nivel de zona (~260 zonas en NYC), no de calle
  ni intersección. Las preguntas sobre congestión y concentración de demanda
  se responden a nivel de zona; no es posible identificar calles específicas.

- Al ser archivos mensuales sin API, el control de qué periodos ya fueron
  procesados debe implementarse dentro del pipeline mediante un watermark.
  La fuente no ofrece mecanismo de "dame lo nuevo desde X".

- El esquema cambia entre años: a partir de 2025 se agregó la columna
  `cbd_congestion_fee`. El pipeline debe manejar la unión de archivos con
  esquemas distintos mediante `mergeSchema` o mediante un esquema canónico
  explícito en Silver. La estrategia se define en el ADR 002, posterior al
  perfilado de datos.
