"""Capa gold: laboratorio de transformación GIS → CIM/ADMS del proyecto simulador_modelo.

Genera inventarios GIS/CIM e instancias CIM desde los datos procesados en silver.
"""
import base64
import json
import struct
from functools import reduce

from pyspark import pipelines as dp
from pyspark.sql.functions import (
    array_contains,
    coalesce,
    col,
    collect_set,
    concat,
    count,
    create_map,
    element_at,
    explode,
    lit,
    lpad,
    min,
    posexplode,
    round,
    size,
    split,
    udf,
    when,
)
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)

SILVER = "workspace.simulador_modelo_silver"
GOLD = "workspace.simulador_modelo_gold"

# Snapshot GIS fuente de la generación (landing/XML_GIS/SIGEL_0901_PARCIAL/).
FUENTE_SNAPSHOT = "SIGEL_0901_PARCIAL.xml"
_MAPA_VACIO = lit(None).cast("map<string,string>")


@dp.materialized_view(name=f"{GOLD}.inventario_gis")
def inventario_gis():
    """Registros GIS por archivo y feature class."""
    registros = spark.read.table(f"{SILVER}.gis_registros")
    return registros.groupBy(
        "archivo", element_at(col("campos"), "DATASET").alias("dataset")
    ).agg(count(col("*")).alias("registros"))


@dp.materialized_view(name=f"{GOLD}.inventario_cim")
def inventario_cim():
    """Instancias CIM por archivo y clase, con un mRID de ejemplo."""
    instancias = spark.read.table(f"{SILVER}.cim_instancias")
    return instancias.groupBy("archivo", "clase").agg(
        count(col("*")).alias("instancias"), min("mrid").alias("mrid_ejemplo")
    )


# NOTE: Remaining GIS-to-CIM transformation logic is retained below; only the
# project-specific Unity Catalog schema references were renamed.
