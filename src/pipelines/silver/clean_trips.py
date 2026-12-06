"""
Transformación Silver de viajes de taxi NYC.

Lee incrementalmente de Bronze, normaliza nombres y tipos, deriva columnas,
aplica reglas de calidad y separa los registros imposibles a cuarentena.
"""

import logging
import os
import time
import uuid
from datetime import datetime
from pathlib import Path

import yaml
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

log = logging.getLogger("silver.clean")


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

# Columnas de origen que definen la identidad de un viaje.
# Se usan para construir la surrogate key.
COLUMNAS_IDENTIDAD = [
    "vendor_id",
    "pickup_datetime",
    "dropoff_datetime",
    "pickup_location_id",
    "dropoff_location_id",
    "trip_distance_miles",
    "total_amount",
]


# ─── Setup ──────────────────────────────────────────────────

def setup_logging(level: int = logging.INFO) -> None:
    """Configura el logging raíz."""
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s | %(levelname)-8s | %(name)s | %(message)s",
        force=True,
    )
    logging.getLogger("silver").setLevel(level)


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
    rows_quarantined: int = 0,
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
            "ended_at":         F.current_timestamp(),
            "status":           F.lit(status),
            "rows_written":     F.lit(rows_written).cast("bigint"),
            "rows_quarantined": F.lit(rows_quarantined).cast("bigint"),
            "error_message":    F.lit(error[:1000] if error else None),
        }
        DeltaTable.forName(spark, audit_table).update(
            condition=F.col("run_id") == run_id,
            set=cambios,
        )
        log.info("Corrida cerrada | run_id=%s status=%s", run_id, status)
    except Exception:
        log.warning("No se pudo cerrar la auditoría | run_id=%s", run_id, exc_info=True)


# ─── Lógica pura — testeable sin cluster ────────────────────

def normalize_columns(df: DataFrame) -> DataFrame:
    """Renombra las columnas de origen a snake_case y normaliza tipos.

    Bronze preserva los nombres que vienen del proveedor (VendorID, tpep_*).
    Silver expone nombres consistentes para el consumidor.
    """
    mapeo = {
        "VendorID":              "vendor_id",
        "tpep_pickup_datetime":  "pickup_datetime",
        "tpep_dropoff_datetime": "dropoff_datetime",
        "PULocationID":          "pickup_location_id",
        "DOLocationID":          "dropoff_location_id",
        "trip_distance":         "trip_distance_miles",
        "RatecodeID":            "rate_code_id",
        "Airport_fee":           "airport_fee",
    }

    for viejo, nuevo in mapeo.items():
        if viejo in df.columns:
            df = df.withColumnRenamed(viejo, nuevo)

    return (
        df
        .withColumn("vendor_id",           F.col("vendor_id").cast("int"))
        .withColumn("passenger_count",     F.col("passenger_count").cast("int"))
        .withColumn("rate_code_id",        F.col("rate_code_id").cast("int"))
        .withColumn("payment_type",        F.col("payment_type").cast("int"))
        .withColumn("pickup_location_id",  F.col("pickup_location_id").cast("int"))
        .withColumn("dropoff_location_id", F.col("dropoff_location_id").cast("int"))
    )


def add_derived_columns(df: DataFrame) -> DataFrame:
    """Agrega columnas calculadas una sola vez, aquí y no en cada consulta.

    - duration_minutes: la usan las preguntas 2 y 5
    - pickup_date: derivada del DATO, no del nombre del archivo
    - pickup_hour / pickup_dayofweek: dimensiones de las preguntas 1, 2, 5, 6
    """
    return (
        df
        .withColumn(
            "duration_minutes",
            (F.unix_timestamp("dropoff_datetime") - F.unix_timestamp("pickup_datetime")) / 60.0,
        )
        .withColumn("pickup_date",      F.to_date("pickup_datetime"))
        .withColumn("pickup_hour",      F.hour("pickup_datetime"))
        .withColumn("pickup_dayofweek", F.dayofweek("pickup_datetime"))
    )


def add_quality_flags(df: DataFrame) -> DataFrame:
    """Marca los registros válidos pero incompletos o sospechosos.

    Estos NO se cuarentenan: son viajes reales. La bandera deja que cada
    consumidor decida si los incluye.

    - has_payment_info: 29% de los registros no traen método de pago.
      Solo la pregunta 4 lo necesita; las otras cinco no.
    - is_reversal: montos negativos, correcciones contables del vendor 2.
      Las preguntas de ingreso deben excluirlos.
    - is_zero_distance: la pregunta 2 divide entre distancia.
    """
    return (
        df
        .withColumn("has_payment_info",
                    (F.col("payment_type").isNotNull()) & (F.col("payment_type") != 0))
        .withColumn("is_reversal",
                    F.col("total_amount") < 0)
        .withColumn("is_zero_distance",
                    F.col("trip_distance_miles") == 0)
    )


def add_rejection_reason(df: DataFrame, max_distancia: float) -> DataFrame:
    """Marca con un motivo los registros físicamente imposibles.

    Un registro con rejection_reason distinto de NULL va a cuarentena.
    Todas las reglas de rechazo viven aquí, en un solo lugar.
    """
    return df.withColumn(
        "rejection_reason",
        F.when(F.col("pickup_datetime").isNull() | F.col("dropoff_datetime").isNull(),
               F.lit("timestamp_nulo"))
         .when(F.col("duration_minutes") <= 0,
               F.lit("duracion_no_positiva"))
         .when(F.col("trip_distance_miles") < 0,
               F.lit("distancia_negativa"))
         .when(F.col("trip_distance_miles") > max_distancia,
               F.lit("distancia_imposible"))
         .when(F.col("total_amount").isNull(),
               F.lit("monto_nulo"))
         .otherwise(F.lit(None).cast("string")),
    )


def add_surrogate_key(df: DataFrame) -> DataFrame:
    """Genera una llave única y determinista por viaje.

    El dataset no tiene llave natural: verificamos 47 registros idénticos
    en un solo mes. Por eso la llave es hash(identidad) + secuencia,
    que distingue duplicados legítimos sin tirarlos.
    """
    hash_cols = [F.col(c).cast("string") for c in COLUMNAS_IDENTIDAD]
    ventana = Window.partitionBy("_identity_hash").orderBy(F.lit(1))

    return (
        df
        .withColumn("_identity_hash", F.sha2(F.concat_ws("||", *hash_cols), 256))
        .withColumn("_dup_seq", F.row_number().over(ventana))
        .withColumn("trip_sk", F.concat_ws("-", F.col("_identity_hash"), F.col("_dup_seq")))
        .drop("_identity_hash", "_dup_seq")
    )


def transform(df: DataFrame, run_id: str, max_distancia: float) -> DataFrame:
    """Aplica toda la transformación Silver en orden.

    El orden importa: las derivadas antes de las reglas que las usan.
    """
    return (
        df
        .transform(normalize_columns)
        .transform(add_derived_columns)
        .transform(add_quality_flags)
        .transform(lambda d: add_rejection_reason(d, max_distancia))
        .transform(add_surrogate_key)
        .withColumn("_silver_run_id", F.lit(run_id))
        .withColumn("_processed_at", F.current_timestamp())
    )


# ─── I/O ────────────────────────────────────────────────────

def read_bronze(spark, bronze_table: str) -> DataFrame:
    """Lee Bronze como stream: solo procesa lo nuevo desde el último checkpoint."""
    log.info("Leyendo de %s", bronze_table)
    return spark.readStream.table(bronze_table)


def write_silver(
    df: DataFrame,
    silver_table: str,
    quarantine_table: str,
    checkpoint: str,
    run_id: str,
    max_distancia: float,
) -> tuple[int, int]:
    """Escribe a Silver y a cuarentena desde un mismo stream.

    Un stream no puede escribir a dos destinos con writeStream directo.
    foreachBatch entrega cada micro-batch como DataFrame normal, y ahí
    sí se puede escribir a donde haga falta.

    Returns:
        (filas_validas, filas_cuarentena)
    """
    conteos = {"validas": 0, "cuarentena": 0}

    def procesar_batch(batch_df: DataFrame, batch_id: int) -> None:
        transformado = transform(batch_df, run_id, max_distancia)
        transformado.cache()

        validos = transformado.filter(F.col("rejection_reason").isNull()).drop("rejection_reason")
        rechazados = transformado.filter(F.col("rejection_reason").isNotNull())

        n_validos = validos.count()
        n_rechazados = rechazados.count()

        # _rescued_data no vacío siempre significa que el origen cambió
        if "_rescued_data" in transformado.columns:
            n_rescatados = transformado.filter(F.col("_rescued_data").isNotNull()).count()
            if n_rescatados:
                log.error("%s filas con datos rescatados — revisar el origen",
                          f"{n_rescatados:,}")

        validos.write.mode("append").option("mergeSchema", "true").saveAsTable(silver_table)

        if n_rechazados:
            rechazados.write.mode("append").option("mergeSchema", "true").saveAsTable(quarantine_table)

        conteos["validas"] += n_validos
        conteos["cuarentena"] += n_rechazados

        log.info("Batch %d | válidos=%s | cuarentena=%s",
                 batch_id, f"{n_validos:,}", f"{n_rechazados:,}")

        transformado.unpersist()

    log.info("Escribiendo a %s", silver_table)

    query = (
        df.writeStream
        .option("checkpointLocation", checkpoint)
        .trigger(availableNow=True)
        .foreachBatch(procesar_batch)
        .start()
    )

    limite = time.time() + 1800
    while query.isActive and time.time() < limite:
        time.sleep(5)

    if query.isActive:
        log.warning("El stream no terminó en 30 min, deteniéndolo")
        query.stop()

    exc = query.exception()
    if exc is not None:
        raise exc

    return conteos["validas"], conteos["cuarentena"]


# ─── Orquestación ───────────────────────────────────────────

def main(config_path: str) -> None:
    inicio = time.time()
    log.info("=== Inicio transformación Silver ===")

    cfg = load_config(config_path)
    bronze     = cfg["tables"]["bronze_trips"]
    silver     = cfg["tables"]["silver_trips"]
    cuarentena = cfg["tables"]["silver_quarantine"]
    auditoria  = cfg["tables"]["pipeline_runs"]
    checkpoint = cfg["paths"]["checkpoint_silver"]

    max_distancia = cfg["quality"]["max_trip_distance_miles"]
    max_cuarentena_pct = cfg["quality"]["max_quarantine_pct"]

    run_id = start_run(spark, auditoria, "silver_clean_trips")

    try:
        stream = read_bronze(spark, bronze)
        validas, rechazadas = write_silver(
            stream, silver, cuarentena, checkpoint, run_id, max_distancia
        )

        total_procesado = validas + rechazadas
        pct = (rechazadas / total_procesado) if total_procesado else 0.0

        if pct > max_cuarentena_pct:
            raise ValueError(
                f"Tasa de cuarentena {pct:.2%} supera el umbral de "
                f"{max_cuarentena_pct:.2%}: {rechazadas:,} de {total_procesado:,}"
            )

        finish_run(
            spark, auditoria, run_id, "success",
            rows_written=validas, rows_quarantined=rechazadas,
        )

        dur = time.time() - inicio
        log.info(
            "=== Fin Silver | run_id=%s | válidas=%s | cuarentena=%s (%.2f%%) | %.1fs ===",
            run_id, f"{validas:,}", f"{rechazadas:,}", pct * 100, dur,
        )

    except Exception as e:
        finish_run(spark, auditoria, run_id, "failed", error=str(e))
        log.error("Falló la transformación Silver | run_id=%s", run_id, exc_info=True)
        raise


if __name__ == "__main__":
    setup_logging()
    main(CONFIG_PATH)
