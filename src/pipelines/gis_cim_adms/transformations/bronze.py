"""Capa bronze: ingesta incremental (Auto Loader) de archivos del proyecto simulador_modelo."""

from pyspark import pipelines as dp

LANDING = "/Volumes/workspace/simulador_modelo/landing"
BRONZE = "workspace.simulador_modelo_bronze"


@dp.table(name=f"{BRONZE}.st_xml_gis")
def st_xml_gis():
    """XMLs de origen GIS (workspace ESRI Interchange), un archivo = una fila."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.{XML,xml}")
        .load(f"{LANDING}/XML_GIS")
    )


@dp.table(name=f"{BRONZE}.st_xml_cim_adms")
def st_xml_cim_adms():
    """XMLs CIM de referencia (RDF/XML CIM17v38 + extensiones Schneider ADMS)."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.{XML,xml}")
        .load(f"{LANDING}/CIM_ADMS")
    )


@dp.table(name=f"{BRONZE}.st_conocimiento")
def st_conocimiento():
    """Documentación de conocimiento del proyecto (PDFs, zips)."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.{pdf,zip}")
        .load(f"{LANDING}/conocimiento")
    )
