"""
Construcción de la capa Gold de viajes de taxi NYC.

Lee de Silver, agrega a cada grain de consumo y une contra la dimensión
de zonas. Cada mart responde una o dos de las seis preguntas de negocio.

Patrón clave: AGREGAR antes de UNIR. El join contra dim_zone ocurre
sobre decenas de miles de filas, no sobre los 14.6M de Silver.
"""

import logging
import os
import time
import uuid
from datetime import datetime
from pathlib import Path

import yaml
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

log = logging.getLogger("gold.marts")


def ruta_config() -> Path:
    """Encuentra configs/dev.yaml sin depender de dónde se ejecute."""
    if os.environ.get("NYC_CONFIG_PATH"):
        return Path(os.environ["NYC_CONFIG_PATH"])

    aqui = Path(__file__).resolve()
    for carpeta in [aqui, *aqui.parents]:
        candidato = carpeta / "configs" / "dev.yaml"
        if candidato.is_file():
            return candidato

    raise FileNotFoundError(
        "No encontré configs/dev.yaml. Define NYC_CONFIG_PATH o ejecuta desde el repo."
    )


CONFIG_PATH = ruta_config()

# ─── Setup ──────────────────────────────────────────────────

def setup_logging(level: int = logging.INFO) -> None:
    """Configura el logging raíz."""
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        force=True,
    )
    logging.getLogger("gold").setLevel(level)


def load_config(path: str) -> dict:
    """Carga la configuración del ambiente."""
    with open(path) as f:
        cfg = yaml.safe_load(f)
    log.info("Config cargada desde %s", path)
    return cfg


# ─── Auditoría ──────────────────────────────────────────────

def start_run(spark, audit_table: str, pipeline: str) -> str:
    """Registra el inicio de una corrida y devuelve su run_id."""
    run_id = str(uuid.uuid4())

    fila = [(run_id, pipeline, datetime.now(), None, "running", None, None, None, None)]
    esquema = """
        run_id STRING, pipeline STRING, started_at TIMESTAMP, ended_at TIMESTAMP,
        status STRING, files_processed INT, rows_written BIGINT,
        rows_quarantined BIGINT, error_message STRING
    """
    spark.createDataFrame(fila, esquema).write.mode("append").saveAsTable(audit_table)

    log.info("Corrida iniciada | run_id=%s", run_id)
    return run_id


def finish_run(
    spark,
    audit_table: str,
    run_id: str,
    status: str,
    rows_written: int = 0,
    error: str | None = None,
) -> None:
    """Cierra la corrida en la tabla de auditoría.

    Nunca lanza excepción: la observabilidad no debe tumbar el pipeline.
    """
    # Import local: delta-spark solo existe en Databricks.
    # A nivel de módulo haría intestables las funciones puras.
    from delta.tables import DeltaTable

    try:
        cambios = {
            "ended_at":      F.current_timestamp(),
            "status":        F.lit(status),
            "rows_written":  F.lit(rows_written).cast("bigint"),
            "error_message": F.lit(error[:1000] if error else None),
        }
        DeltaTable.forName(spark, audit_table).update(
            condition=F.col("run_id") == run_id,
            set=cambios,
        )
        log.info("Corrida cerrada | run_id=%s status=%s", run_id, status)
    except Exception:
        log.warning("No se pudo cerrar la auditoría | run_id=%s", run_id, exc_info=True)


# ─── Dimensión ──────────────────────────────────────────────

def build_dim_zone(spark, lookup_csv: str) -> DataFrame:
    """Construye la dimensión de zonas desde el lookup de TLC.

    265 filas con jerarquía borough → zona. Es la dimensión que juega
    dos roles en la fact table (origen y destino).
    """
    return (
        spark.read
        .option("header", "true")
        .option("inferSchema", "true")
        .csv(lookup_csv)
        .select(
            F.col("LocationID").cast("int").alias("location_id"),
            F.col("Borough").alias("borough"),
            F.col("Zone").alias("zone"),
            F.col("service_zone"),
        )
    )


# ─── Marts — lógica pura ────────────────────────────────────

def build_mart_demanda(silver: DataFrame, dim_zone: DataFrame) -> DataFrame:
    """Demanda e ingreso por minuto, por zona de origen y momento.

    Responde:
      Q1 — ¿Dónde y cuándo se concentra la demanda?
      Q5 — ¿Qué viajes no pagan el tiempo invertido?

    Excluye reversas: son correcciones contables, no viajes.
    """
    agregado = (
        silver
        .filter(~F.col("is_reversal"))
        .groupBy("pickup_location_id", "pickup_hour", "pickup_dayofweek")
        .agg(
            F.count("*").alias("viajes"),
            F.round(F.avg("total_amount"), 2).alias("ingreso_promedio"),
            F.round(F.sum("total_amount"), 2).alias("ingreso_total"),
            F.round(F.avg("duration_minutes"), 2).alias("duracion_promedio_min"),
            # Ingreso por minuto ocupado: la métrica de la pregunta 5
            F.round(F.avg(F.col("total_amount") / F.col("duration_minutes")), 2)
             .alias("ingreso_por_minuto"),
        )
    )

    return (
        agregado
        .join(dim_zone, agregado.pickup_location_id == dim_zone.location_id, "left")
        .select(
            F.col("pickup_location_id"),
            F.col("borough").alias("pickup_borough"),
            F.col("zone").alias("pickup_zone"),
            F.col("pickup_hour"),
            F.col("pickup_dayofweek"),
            F.col("viajes"),
            F.col("ingreso_promedio"),
            F.col("ingreso_total"),
            F.col("duracion_promedio_min"),
            F.col("ingreso_por_minuto"),
        )
    )


def build_mart_rutas(silver: DataFrame, dim_zone: DataFrame) -> DataFrame:
    """Métricas por ruta (origen → destino) y hora.

    Responde:
      Q2 — ¿Dónde los viajes son más lentos de lo esperado?
      Q3 — ¿Qué rutas generan más ingreso por viaje?

    Grain fino (con hora) para que Q3 pueda agregar hacia arriba.

    Nota sobre agregación condicional: min_por_milla solo tiene sentido
    con distancia > 0. En vez de filtrar el mart entero (y perder 2.9%
    de filas para Q3, que no necesita distancia), la métrica se calcula
    solo sobre las filas válidas.
    """
    con_distancia = F.col("trip_distance_miles") > 0

    agregado = (
        silver
        .filter(~F.col("is_reversal"))
        .groupBy("pickup_location_id", "dropoff_location_id", "pickup_hour")
        .agg(
            F.count("*").alias("viajes"),
            F.round(F.avg("total_amount"), 2).alias("ingreso_promedio"),
            F.round(F.avg("trip_distance_miles"), 2).alias("distancia_promedio_mi"),
            F.round(F.avg("duration_minutes"), 2).alias("duracion_promedio_min"),
            # Solo sobre viajes con distancia conocida
            F.round(
                F.avg(F.when(con_distancia,
                             F.col("duration_minutes") / F.col("trip_distance_miles"))),
                2,
            ).alias("min_por_milla"),
            F.sum(F.when(con_distancia, 1).otherwise(0)).alias("viajes_con_distancia"),
        )
    )

    pu = dim_zone.alias("pu")
    do = dim_zone.alias("do")

    return (
        agregado.alias("a")
        .join(pu, F.col("a.pickup_location_id")  == F.col("pu.location_id"), "left")
        .join(do, F.col("a.dropoff_location_id") == F.col("do.location_id"), "left")
        .select(
            F.col("a.pickup_location_id"),
            F.col("pu.borough").alias("pickup_borough"),
            F.col("pu.zone").alias("pickup_zone"),
            F.col("a.dropoff_location_id"),
            F.col("do.borough").alias("dropoff_borough"),
            F.col("do.zone").alias("dropoff_zone"),
            F.col("a.pickup_hour"),
            F.col("a.viajes"),
            F.col("a.ingreso_promedio"),
            F.col("a.distancia_promedio_mi"),
            F.col("a.duracion_promedio_min"),
            F.col("a.min_por_milla"),
            F.col("a.viajes_con_distancia"),
        )
    )


def build_mart_propinas(silver: DataFrame, dim_zone: DataFrame) -> DataFrame:
    """Propinas por método de pago y zona de origen.

    Responde:
      Q4 — ¿Cómo varía la propina por método de pago y zona?

    ADVERTENCIA DE INTERPRETACIÓN: los pagos en efectivo (payment_type 2)
    no registran propina en la fuente. Sus ceros significan "no capturado",
    no "no dejó propina". Comparar propinas entre métodos de pago produce
    una conclusión falsa; solo es válido comparar DENTRO de pagos con tarjeta.

    Se excluyen las filas sin método de pago (29% del origen): esta es la
    única pregunta que lo necesita.
    """
    agregado = (
        silver
        .filter(F.col("has_payment_info") & ~F.col("is_reversal"))
        .groupBy("payment_type", "pickup_location_id")
        .agg(
            F.count("*").alias("viajes"),
            F.round(F.avg("tip_amount"), 2).alias("propina_promedio"),
            F.round(F.avg("fare_amount"), 2).alias("tarifa_promedio"),
            F.round(
                F.avg(F.when(F.col("fare_amount") > 0,
                             F.col("tip_amount") / F.col("fare_amount"))) * 100,
                2,
            ).alias("pct_propina"),
        )
        .withColumn(
            "propina_confiable",
            F.col("payment_type") == 1,   # solo tarjeta registra propina
        )
    )

    return (
        agregado
        .join(dim_zone, agregado.pickup_location_id == dim_zone.location_id, "left")
        .select(
            F.col("payment_type"),
            F.col("pickup_location_id"),
            F.col("borough").alias("pickup_borough"),
            F.col("zone").alias("pickup_zone"),
            F.col("viajes"),
            F.col("propina_promedio"),
            F.col("tarifa_promedio"),
            F.col("pct_propina"),
            F.col("propina_confiable"),
        )
    )


def build_mart_balance(silver: DataFrame, dim_zone: DataFrame) -> DataFrame:
    """Desbalance de flotilla: salidas contra llegadas por zona y hora.

    Responde:
      Q6 — ¿En qué zonas se desbalancea la flotilla?

    Cada viaje genera DOS eventos: una salida en su zona de origen y una
    llegada en su zona de destino. Por eso el fact se despivotea.

    CRÍTICO: este mart solo cuenta eventos, nunca suma dinero. Al duplicar
    la fila del viaje, cualquier medida aditiva se contaría dos veces.

    Limitación conocida: el dataset no trae identificador de vehículo, así
    que no se puede medir el recorrido vacío real. El ratio salidas/llegadas
    es un proxy del desbalance estructural (ver ADR 001).
    """
    salidas = silver.select(
        F.col("pickup_location_id").alias("location_id"),
        F.col("pickup_hour").alias("hora"),
        F.lit("salida").alias("rol"),
    )

    llegadas = silver.select(
        F.col("dropoff_location_id").alias("location_id"),
        F.hour("dropoff_datetime").alias("hora"),
        F.lit("llegada").alias("rol"),
    )

    eventos = salidas.unionByName(llegadas)

    agregado = (
        eventos
        .groupBy("location_id", "hora")
        .pivot("rol", ["salida", "llegada"])
        .count()
        .fillna(0, subset=["salida", "llegada"])
        .withColumnRenamed("salida", "salidas")
        .withColumnRenamed("llegada", "llegadas")
        .withColumn(
            "ratio_balance",
            F.round(F.col("salidas") / F.nullif(F.col("llegadas"), F.lit(0)), 3),
        )
    )

    return (
        agregado
        .join(dim_zone, agregado.location_id == dim_zone.location_id, "left")
        .select(
            agregado.location_id,
            F.col("borough"),
            F.col("zone"),
            F.col("hora"),
            F.col("salidas"),
            F.col("llegadas"),
            F.col("ratio_balance"),
        )
    )


# ─── I/O ────────────────────────────────────────────────────

def write_mart(df: DataFrame, tabla: str, run_id: str) -> int:
    """Reconstruye un mart completo.

    Overwrite en vez de incremental: los marts son agregados pequeños
    (máximo 1.7M filas) y reconstruirlos es idempotente por definición.
    Un mart incremental sería más rápido pero requiere lógica de
    reconciliación que a esta escala no se paga.
    """
    filas = (
        df
        .withColumn("_gold_run_id", F.lit(run_id))
        .withColumn("_built_at", F.current_timestamp())
    )

    (filas.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tabla))

    n = spark.table(tabla).count()
    log.info("%s | %s filas", tabla, f"{n:,}")
    return n


# ─── Orquestación ───────────────────────────────────────────

def main(config_path: str) -> None:
    inicio = time.time()
    log.info("=== Inicio construcción Gold ===")

    cfg = load_config(config_path)
    silver_tabla = cfg["tables"]["silver_trips"]
    auditoria    = cfg["tables"]["pipeline_runs"]
    lookup_csv   = cfg["paths"]["zone_lookup"]
    marts        = cfg["tables"]["gold"]

    run_id = start_run(spark, auditoria, "gold_build_marts")

    try:
        silver = spark.table(silver_tabla)

        dim_zone = build_dim_zone(spark, lookup_csv)
        dim_zone.write.format("delta").mode("overwrite") \
                .option("overwriteSchema", "true").saveAsTable(marts["dim_zone"])
        log.info("%s | %d zonas", marts["dim_zone"], dim_zone.count())

        # Releer la dimensión ya materializada: Spark conoce su tamaño
        # y decide el broadcast con estadísticas reales.
        dim = spark.table(marts["dim_zone"])

        total = 0
        total += write_mart(build_mart_demanda(silver, dim),  marts["demanda"],  run_id)
        total += write_mart(build_mart_rutas(silver, dim),    marts["rutas"],    run_id)
        total += write_mart(build_mart_propinas(silver, dim), marts["propinas"], run_id)
        total += write_mart(build_mart_balance(silver, dim),  marts["balance"],  run_id)

        finish_run(spark, auditoria, run_id, "success", rows_written=total)

        dur = time.time() - inicio
        log.info("=== Fin Gold | run_id=%s | filas=%s | %.1fs ===",
                 run_id, f"{total:,}", dur)

    except Exception as e:
        finish_run(spark, auditoria, run_id, "failed", error=str(e))
        log.error("Falló la construcción Gold | run_id=%s", run_id, exc_info=True)
        raise


if __name__ == "__main__":
    setup_logging()
    main(CONFIG_PATH)
