# ADR 003 — Layout físico y umbral de distancia

**Fecha:** 2026-11-08
**Estado:** Aceptada

## Contexto

Dos decisiones que se tomaron con datos en la mano, no por intuición: cómo se
organizan físicamente las tablas, y dónde se corta la distancia de un viaje.

## Decisión 1 — Sin particiones, con liquid clustering

`silver.trips` se escribe sin particionar, con
`CLUSTER BY (pickup_date, pickup_location_id)`.

### La estimación de capacidad

```
~60 MB por mes en Parquet  ×  120 meses (10 años)  =  ~7 GB
450 millones de filas
```

Siete gigabytes. El reflejo de particionar por fecha produce esto:

```
10 años × 365 días        =  3,650 particiones
7,000 MB ÷ 3,650          =  ~1.9 MB por partición
Tamaño óptimo en Delta    =  128 MB – 1 GB
```

Entre 60 y 500 veces por debajo del óptimo: es el **small files problem**,
autoinfligido.

### Por qué clustering y no "nada"

Sin clustering, el único data skipping son las estadísticas min/max por archivo.
Si los datos no están ordenados por la columna de filtro, los rangos se
traslapan entre archivos y Spark termina abriendo casi todo.

El clustering **aprieta los rangos** para que esas estadísticas sirvan. No
ordena por ordenar.

Liquid clustering sobre Z-ORDER porque:

| | Z-ORDER | Liquid clustering |
|---|---|---|
| Cambiar las columnas clave | reescribir la tabla | `ALTER TABLE` |
| Costo de re-optimizar | proporcional a la tabla | proporcional a lo nuevo |
| Se degrada con cada escritura | sí, hay que re-ejecutar | reorganiza incremental |

## Decisión 2 — Umbral de distancia: 150 millas

### La evidencia

```
Rango (millas)    Viajes
050-100            1,839   ████████████████████
100-150              150   ██
150-300               81   █
300+                 433   █████     ← ¿por qué sube?
```

Una distribución real de distancias **decae monótonamente**: entre más lejos,
menos viajes. El repunte por encima de 300 rompe ese patrón, lo que indica error
de medición y no viajes largos.

150 millas cubre el rango geográficamente plausible — Filadelfia está a ~95
millas de NYC, Montauk a ~120 — y excluye la cola anómala.

Rechaza 514 filas de 14.6M: **0.004%**.

## Alternativas consideradas

**Particionar por fecha.** Descartada: 1.9 MB por partición. El beneficio del
partition pruning no compensa la fragmentación en archivos diminutos.

**Particionar por año.** Descartada: 10 particiones de ~700 MB dan tamaños de
archivo sanos, pero con solo 10 valores el pruning aporta poco. Liquid
clustering cubre el mismo caso sin fijar la estructura.

**Umbral de 100 millas.** Descartada: cortaría viajes legítimos a Filadelfia o
Montauk sin ganar nada — la basura real está por encima de 300.

**Umbral de 300 millas.** Descartada: dejaría pasar las 81 filas del rango
150-300, que no tienen explicación geográfica plausible.

## Consecuencias

- Las consultas que **no** filtren por `pickup_date` ni `pickup_location_id` no
  obtienen skipping. Si el patrón de consulta cambia, hay que reevaluar las
  claves de clustering — con liquid clustering es un `ALTER TABLE`, no una
  reescritura.
- `OPTIMIZE` hay que ejecutarlo periódicamente. Es incremental, pero no gratis
  ni automático.
- El umbral de 150 millas es específico de NYC. Trasladar este pipeline a otra
  ciudad exige rehacer el análisis de distribución, no copiar el número.
- Estas decisiones valen hasta ~1 TB. Más allá, particionar vuelve a entrar en
  la conversación.
