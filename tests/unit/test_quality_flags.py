"""Tests de las banderas de calidad de Silver.

Estas banderas son el contrato con Gold: un consumidor que no las use
va a sumar reversas y a comparar propinas que no existen.
"""

from pipelines.silver.clean_trips import add_quality_flags

ESQUEMA = "payment_type int, total_amount double, trip_distance_miles double"


def _fila(spark, payment_type, total_amount, distancia):
    df = spark.createDataFrame([(payment_type, total_amount, distancia)], ESQUEMA)
    return add_quality_flags(df).collect()[0]


def test_payment_type_cero_marca_sin_info_de_pago(spark):
    """El 29% del origen. Son viajes reales sin metadata de pago."""
    assert _fila(spark, 0, 25.0, 3.2)["has_payment_info"] is False


def test_payment_type_nulo_marca_sin_info_de_pago(spark):
    assert _fila(spark, None, 25.0, 3.2)["has_payment_info"] is False


def test_payment_type_valido_marca_con_info_de_pago(spark):
    assert _fila(spark, 1, 25.0, 3.2)["has_payment_info"] is True


def test_monto_negativo_marca_reversa(spark):
    assert _fila(spark, 1, -25.0, 3.2)["is_reversal"] is True


def test_monto_positivo_no_marca_reversa(spark):
    assert _fila(spark, 1, 25.0, 3.2)["is_reversal"] is False


def test_distancia_cero_se_marca(spark):
    assert _fila(spark, 1, 25.0, 0.0)["is_zero_distance"] is True


def test_distancia_positiva_no_se_marca(spark):
    assert _fila(spark, 1, 25.0, 3.2)["is_zero_distance"] is False
