# Databricks notebook source
"""Entrypoint de la transformación Silver.

El módulo define las funciones; este notebook las ejecuta.
Esa separación es lo que permite importar el módulo en los tests
sin disparar el pipeline.

Requiere cluster clásico: en serverless el stream no termina (ver runbook).
"""

import sys
from pathlib import Path

# La raíz del repo se deduce de la ubicación del propio notebook, para que
# funcione en cualquier workspace y con cualquier usuario. Sin esto, la ruta
# queda atada a una cuenta concreta y el notebook solo corre en una máquina.
_ctx = dbutils.notebook.entry_point.getDbutils().notebook().getContext()
_raiz = Path(_ctx.notebookPath().get()).parent.parent   # notebooks/ -> raíz

sys.path.append(f"/Workspace{_raiz}/src")

from pipelines.silver.clean_trips import CONFIG_PATH, main, setup_logging

setup_logging()
main(CONFIG_PATH)
