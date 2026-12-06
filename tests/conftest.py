"""Configuración compartida de pytest.

Los tests corren con Spark local, sin cluster ni credenciales de Databricks.
Esa es la condición para que el CI pueda ejecutarlos.
"""

import os
import sys
from pathlib import Path

# Driver y worker DEBEN usar el mismo intérprete. Si no, Spark aborta con
# PYTHON_VERSION_MISMATCH.
#
# Esto se fija aquí, antes de importar pyspark, y no en la shell de cada
# quien: un SPARK_HOME o un PYSPARK_PYTHON viejo en el ~/.zshrc de alguien
# rompe la suite en su máquina y en ninguna otra. La prueba no debe depender
# del ambiente del desarrollador — debe imponerlo.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ.pop("SPARK_HOME", None)

import pytest  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

# Hace importable src/ sin instalar el paquete
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))


@pytest.fixture(scope="session")
def spark():
    """Sesión local de Spark, una sola para toda la suite.

    scope="session" importa: arrancar Spark toma segundos. Con scope por test,
    veinte tests serían minutos.
    """
    sesion = (
        SparkSession.builder
        .master("local[2]")
        .appName("nyc-taxi-tests")
        # El default de 200 particiones es absurdo para DataFrames de 3 filas
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    sesion.sparkContext.setLogLevel("ERROR")
    yield sesion
    sesion.stop()
