"""
Ingesta Bronze de viajes de taxi NYC desde el landing zone.

Lee archivos Parquet con Auto Loader, agrega metadata de trazabilidad
y los escribe a la tabla Bronze sin transformar el dato crudo.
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

log = logging.getLogger("bronze.ingest")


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
    logging.getLogger("bronze").setLevel(level)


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
    files_processed: int = 0,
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
            "files_processed":  F.lit(files_processed).cast("int"),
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


# ─── Validación del landing ─────────────────────────────────

def validate_landing(spark, landing: str, rejected: str) -> int:
    """Mueve a rejected los archivos que no se pueden leer como Parquet.

    Leer solo .schema toca el footer del archivo, no los datos:
    validar un parquet de 60 MB cuesta milisegundos.

    Returns:
        Cuántos archivos fueron rechazados.
    """
    rechazados = 0

    for f in dbutils.fs.ls(landing):
        if not f.name.endswith(".parquet"):
            continue

        try:
            # El acceso a .schema es el punto: fuerza a Spark a leer el footer
            # del parquet. Si el archivo está corrupto o truncado, truena aquí.
            # No se usa el resultado, solo se provoca la lectura.
            spark.read.parquet(f.path).schema  # noqa: B018
        except Exception as e:
            destino = f"{rejected.rstrip('/')}/{f.name}"
            dbutils.fs.mv(f.path, destino)
            log.error("Archivo rechazado: %s | %s", f.name, str(e)[:200])
            rechazados += 1

    if rechazados:
        log.error("%d archivos movidos a %s", rechazados, rejected)

    return rechazados


# ─── Lógica pura — testeable sin cluster ────────────────────

def add_ingestion_metadata(df: DataFrame, run_id: str) -> DataFrame:
    """Agrega columnas de trazabilidad de ingesta.

    Args:
        df: DataFrame leído de archivos, con columna _metadata disponible.
        run_id: Identificador de la corrida que escribe estas filas.

    Returns:
        El mismo DataFrame con cinco columnas de trazabilidad añadidas.
    """
    return (
        df
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_file_name",   F.col("_metadata.file_name"))
        .withColumn("_file_mtime",  F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_run_id",      F.lit(run_id))
    )


# ─── I/O ────────────────────────────────────────────────────

def read_landing(spark, landing: str, schema_loc: str) -> DataFrame:
    """Abre un stream de Auto Loader sobre el landing zone."""
    log.info("Leyendo de %s", landing)
    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "parquet")
        .option("cloudFiles.schemaLocation", schema_loc)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(landing)
    )


def write_bronze(df: DataFrame, table: str, checkpoint: str) -> int:
    """Escribe a la tabla Bronze y devuelve cuántas filas se procesaron."""
    log.info("Escribiendo a %s", table)

    query = (
        df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpoint)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(table)
    )

    limite = time.time() + 600
    while query.isActive and time.time() < limite:
        time.sleep(5)

    if query.isActive:
        log.warning("El stream no terminó en 10 min, deteniéndolo")
        query.stop()

    # El loop no relanza la excepción del stream; hay que revisarla
    exc = query.exception()
    if exc is not None:
        raise exc

    return sum(p.get("numInputRows", 0) for p in query.recentProgress)


# ─── Orquestación ───────────────────────────────────────────

def main(config_path: str) -> None:
    inicio = time.time()
    log.info("=== Inicio ingesta Bronze ===")

    cfg = load_config(config_path)
    landing    = cfg["paths"]["landing"]
    rejected   = cfg["paths"]["rejected"]
    checkpoint = cfg["paths"]["checkpoint"]
    schema_loc = cfg["paths"]["schema"]
    tabla      = cfg["tables"]["bronze_trips"]
    auditoria  = cfg["tables"]["pipeline_runs"]

    run_id = start_run(spark, auditoria, "bronze_ingest_trips")

    try:
        rechazados = validate_landing(spark, landing, rejected)

        stream = read_landing(spark, landing, schema_loc)
        bronze = add_ingestion_metadata(stream, run_id)
        filas  = write_bronze(bronze, tabla, checkpoint)

        archivos = (
            spark.table(tabla)
            .filter(F.col("_run_id") == run_id)
            .select("_source_file")
            .distinct()
            .count()
        )

        finish_run(
            spark, auditoria, run_id, "success",
            rows_written=filas,
            files_processed=archivos,
            rows_quarantined=rechazados,
        )

        total = spark.table(tabla).count()
        dur   = time.time() - inicio
        log.info(
            "=== Fin ingesta Bronze | run_id=%s | archivos=%d | rechazados=%d | "
            "filas=%s | total=%s | %.1fs ===",
            run_id, archivos, rechazados, f"{filas:,}", f"{total:,}", dur,
        )

    except Exception as e:
        finish_run(spark, auditoria, run_id, "failed", error=str(e))
        log.error("Falló la ingesta Bronze | run_id=%s", run_id, exc_info=True)
        raise


if __name__ == "__main__":
    setup_logging()
    main(CONFIG_PATH)
