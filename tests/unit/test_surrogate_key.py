"""Tests de la surrogate key.

El dataset no tiene llave natural: se verificaron 47 registros idénticos en
un solo mes. La llave tiene que ser determinista Y distinguir duplicados.
"""

from pyspark.sql import functions as F

from pipelines.silver.clean_trips import add_surrogate_key

ESQUEMA = (
    "vendor_id int, pickup_datetime string, dropoff_datetime string, "
    "pickup_location_id int, dropoff_location_id int, "
    "trip_distance_miles double, total_amount double"
)

VIAJE_A = (1, "2026-01-15 10:00:00", "2026-01-15 10:20:00", 161, 237, 3.2, 25.0)
VIAJE_B = (2, "2026-01-15 11:00:00", "2026-01-15 11:30:00", 132, 161, 18.4, 70.0)


def _con_llaves(spark, filas):
    df = (
        spark.createDataFrame(filas, ESQUEMA)
        .withColumn("pickup_datetime", F.to_timestamp("pickup_datetime"))
        .withColumn("dropoff_datetime", F.to_timestamp("dropoff_datetime"))
    )
    return [r["trip_sk"] for r in add_surrogate_key(df).collect()]


def test_viajes_distintos_reciben_llaves_distintas(spark):
    llaves = _con_llaves(spark, [VIAJE_A, VIAJE_B])
    assert len(set(llaves)) == 2


def test_duplicados_exactos_reciben_llaves_distintas(spark):
    """Dos viajes idénticos son dos filas, no una.

    Si la llave fuera solo el hash, un MERGE los colapsaría y se perderían
    datos en silencio.
    """
    llaves = _con_llaves(spark, [VIAJE_A, VIAJE_A, VIAJE_A])
    assert len(llaves) == 3
    assert len(set(llaves)) == 3


def test_la_llave_es_determinista(spark):
    """La misma fila produce la misma llave en corridas distintas.

    Sin esto, reprocesar generaría llaves nuevas y el linaje se rompería.
    """
    primera = _con_llaves(spark, [VIAJE_A, VIAJE_B])
    segunda = _con_llaves(spark, [VIAJE_A, VIAJE_B])
    assert primera == segunda


def test_un_cambio_en_los_datos_cambia_la_llave(spark):
    """Si cambia un atributo de identidad, es otro viaje."""
    modificado = (1, "2026-01-15 10:00:00", "2026-01-15 10:20:00",
                  161, 237, 3.2, 99.0)   # distinto total_amount
    [llave_original] = _con_llaves(spark, [VIAJE_A])
    [llave_modificada] = _con_llaves(spark, [modificado])
    assert llave_original != llave_modificada
