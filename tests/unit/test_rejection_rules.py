"""Tests de las reglas de cuarentena de Silver.

Aquí vive la definición de "dato válido" de todo el proyecto. Si alguien
cambia una regla sin querer, estos tests lo atrapan antes del merge.
"""

from pyspark.sql import functions as F

from pipelines.silver.clean_trips import add_rejection_reason

MAX_DISTANCIA = 150.0

ESQUEMA = (
    "pickup_datetime string, dropoff_datetime string, "
    "trip_distance_miles double, duration_minutes double, total_amount double"
)


def _motivo(spark, pickup, dropoff, distancia, duracion, monto):
    """Arma una fila y devuelve el motivo de rechazo que le asigna la regla."""
    df = spark.createDataFrame(
        [(pickup, dropoff, distancia, duracion, monto)], ESQUEMA
    ).withColumn("pickup_datetime", F.to_timestamp("pickup_datetime")) \
     .withColumn("dropoff_datetime", F.to_timestamp("dropoff_datetime"))

    return add_rejection_reason(df, MAX_DISTANCIA).collect()[0]["rejection_reason"]


# ─── Casos que deben rechazarse ─────────────────────────────

def test_duracion_negativa_se_rechaza(spark):
    """Un dropoff antes del pickup es físicamente imposible."""
    motivo = _motivo(spark, "2026-01-01 10:00:00", "2026-01-01 09:00:00",
                     5.0, -60.0, 25.0)
    assert motivo == "duracion_no_positiva"


def test_duracion_cero_se_rechaza(spark):
    """Cero rompe las preguntas 2 y 5, que dividen entre duración."""
    motivo = _motivo(spark, "2026-01-01 10:00:00", "2026-01-01 10:00:00",
                     5.0, 0.0, 25.0)
    assert motivo == "duracion_no_positiva"


def test_distancia_negativa_se_rechaza(spark):
    motivo = _motivo(spark, "2026-01-01 10:00:00", "2026-01-01 10:20:00",
                     -3.0, 20.0, 25.0)
    assert motivo == "distancia_negativa"


def test_distancia_absurda_se_rechaza(spark):
    """269,000 millas son diez vueltas a la Tierra en un taxi."""
    motivo = _motivo(spark, "2026-01-01 10:00:00", "2026-01-01 10:20:00",
                     269097.48, 20.0, 25.0)
    assert motivo == "distancia_imposible"


def test_monto_nulo_se_rechaza(spark):
    """Regla agregada tras INC-002: cubre cualquier causa de monto nulo."""
    motivo = _motivo(spark, "2026-01-01 10:00:00", "2026-01-01 10:20:00",
                     5.0, 20.0, None)
    assert motivo == "monto_nulo"


def test_timestamp_nulo_se_rechaza(spark):
    motivo = _motivo(spark, None, "2026-01-01 10:20:00", 5.0, 20.0, 25.0)
    assert motivo == "timestamp_nulo"


# ─── Casos que NO deben rechazarse ──────────────────────────
# Tan importantes como los de arriba: una regla demasiado agresiva
# manda datos buenos a cuarentena y nadie se entera.

def test_viaje_normal_pasa(spark):
    motivo = _motivo(spark, "2026-01-01 10:00:00", "2026-01-01 10:20:00",
                     3.2, 20.0, 25.0)
    assert motivo is None


def test_distancia_en_el_umbral_pasa(spark):
    """El umbral es inclusivo: 150 millas exactas es un viaje válido."""
    motivo = _motivo(spark, "2026-01-01 10:00:00", "2026-01-01 13:00:00",
                     150.0, 180.0, 400.0)
    assert motivo is None


def test_distancia_cero_pasa(spark):
    """Posible: cancelación o viaje de media cuadra. Se marca, no se rechaza."""
    motivo = _motivo(spark, "2026-01-01 10:00:00", "2026-01-01 10:05:00",
                     0.0, 5.0, 8.0)
    assert motivo is None


def test_monto_negativo_pasa(spark):
    """Las reversas son correcciones contables: entran marcadas, no se tiran."""
    motivo = _motivo(spark, "2026-01-01 10:00:00", "2026-01-01 10:20:00",
                     3.2, 20.0, -25.0)
    assert motivo is None
