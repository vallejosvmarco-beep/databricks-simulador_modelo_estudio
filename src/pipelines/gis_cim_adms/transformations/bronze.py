"""Capa bronze: ingesta incremental (Auto Loader) de los archivos del laboratorio GIS -> CIM.

Cada archivo XML (workspace ESRI interchange) o documento de conocimiento queda
disponible como una fila con su contenido binario y metadatos.
"""
from pyspark import pipelines as dp

LANDING = "/Volumes/workspace/administrador_modelo_estudio/landing"
BRONZE = "workspace.administrador_modelo_estudio_bronze"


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
    """Documentacion de conocimiento del laboratorio (PDFs, zips)."""
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "binaryFile")
        .option("pathGlobFilter", "*.{pdf,zip}")
        .load(f"{LANDING}/conocimiento")
    )