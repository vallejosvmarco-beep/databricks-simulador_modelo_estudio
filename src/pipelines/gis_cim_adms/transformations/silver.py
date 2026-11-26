"""Capa silver: parseo estructurado del laboratorio GIS -> CIM.

- gis_dominios / gis_campos / gis_registros: del XML ESRI Workspace Interchange
  (dominios codificados, definicion de feature classes y records posicionales).
- cim_instancias: instancias RDF del XML CIM ADMS (clase, mRID, propiedades, referencias).
- conocimiento_parseado: PDFs de conocimiento parseados con ai_parse_document.

La geometria se captura en ambos formatos del interchange ESRI: binaria
(esri:PolylineB -> GEOMETRIA_B64) y normalizada (esri:PolylineN/esri:PointN ->
GEOMETRIA_PUNTOS, lista JSON [[x, y], ...]).
"""
import io
import json
import xml.etree.ElementTree as ET

from pyspark import pipelines as dp
from pyspark.sql.functions import col, element_at, expr, explode, udf
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    MapType,
    StringType,
    StructField,
    StructType,
)

BRONZE = "workspace.administrador_modelo_estudio_bronze"
SILVER = "workspace.administrador_modelo_estudio_silver"

_RDF_ID = "{http://www.w3.org/1999/02/22-rdf-syntax-ns#}ID"
_RDF_RESOURCE = "{http://www.w3.org/1999/02/22-rdf-syntax-ns#}resource"
_XSI_TYPE = "{http://www.w3.org/2001/XMLSchema-instance}type"


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _find_first(elem, localname):
    for child in elem.iter():
        if _local(child.tag) == localname:
            return child
    return None


# ---------------------------------------------------------------- GIS (origen)


def _extraer_valores(dom, dn, campo, seccion, out):
    """Anexa los CodedValues de un Domain a la lista de salida."""
    cvs = _find_first(dom, "CodedValues")
    if cvs is None:
        return
    for cv in cvs:
        nombre = _find_first(cv, "Name")
        codigo = _find_first(cv, "Code")
        out.append(
            {
                "dominio": dn,
                "campo": campo,
                "seccion": seccion,
                "nombre": nombre.text if nombre is not None else None,
                "codigo": codigo.text if codigo is not None else None,
            }
        )


def _dominios_de_fields(elem, seccion, out):
    """Dominios inline dentro de los Field descendientes de elem."""
    for f in elem.iter():
        if _local(f.tag) != "Field":
            continue
        fn = _find_first(f, "Name")
        campo = fn.text if fn is not None else None
        for dom in f:
            if _local(dom.tag) != "Domain":
                continue
            dn = _find_first(dom, "DomainName")
            _extraer_valores(
                dom,
                dn.text if dn is not None else None,
                campo,
                seccion,
                out,
            )


def _parse_gis_dominios(content: bytes):
    """Dominios codificados del XML ESRI Interchange.

    Se capturan con su procedencia (seccion):
    - 'workspace': bloque Domains del WorkspaceDefinition (campo=NULL)
    - 'definicion': dominios inline en los Fields del DataElement
    - 'datos': dominios inline repetidos en Data/Fields del WorkspaceData
    """
    root = ET.fromstring(content)
    out = []
    wd = _find_first(root, "WorkspaceDefinition")
    if wd is not None:
        dominios = _find_first(wd, "Domains")
        if dominios is not None:
            for dom in dominios:
                if _local(dom.tag) != "Domain":
                    continue
                dn = _find_first(dom, "DomainName")
                _extraer_valores(dom, dn.text if dn is not None else None, None, "workspace", out)
        defs = _find_first(wd, "DatasetDefinitions")
        if defs is not None:
            for de in defs:
                if _local(de.tag) == "DataElement":
                    _dominios_de_fields(de, "definicion", out)
    wdata = _find_first(root, "WorkspaceData")
    if wdata is not None:
        for dsd in wdata:
            if _local(dsd.tag) != "DatasetData":
                continue
            _dominios_de_fields(dsd, "datos", out)
    return out


def _parse_gis_campos(content: bytes):
    """Campos de cada feature class (DataElement) del WorkspaceDefinition."""
    root = ET.fromstring(content)
    out = []
    wd = _find_first(root, "WorkspaceDefinition")
    if wd is None:
        return out
    defs = _find_first(wd, "DatasetDefinitions")
    if defs is None:
        return out
    for de in defs:
        if _local(de.tag) != "DataElement":
            continue
        nm = _find_first(de, "Name")
        nm = nm.text if nm is not None else None
        orden = 0
        for f in de.iter():
            if _local(f.tag) != "Field":
                continue
            fn = _find_first(f, "Name")
            out.append(
                {
                    "dataset": nm,
                    "campo": fn.text if fn is not None else None,
                    "orden": orden,
                }
            )
            orden += 1
    return out


def _parse_gis_registros(content: bytes):
    """Records posicionales del WorkspaceData, un map campo->valor por record.

    La geometria se captura en ambos formatos:
    - esri:PolylineB (binaria base64) -> GEOMETRIA_B64
    - esri:PolylineN / esri:PointN (normalizada, X/Y explicitos) -> GEOMETRIA_PUNTOS
    ambas con GEOMETRIA_TIPO. El campo Shape queda a NULL en esos casos.
    """
    root = ET.fromstring(content)
    out = []
    campos_por_dataset = {}
    wd = _find_first(root, "WorkspaceDefinition")
    if wd is not None:
        defs = _find_first(wd, "DatasetDefinitions")
        if defs is not None:
            for de in defs:
                if _local(de.tag) != "DataElement":
                    continue
                nm = _find_first(de, "Name")
                nm = nm.text if nm is not None else None
                campos = []
                for f in de.iter():
                    if _local(f.tag) == "Field":
                        fn = _find_first(f, "Name")
                        campos.append(fn.text if fn is not None else None)
                campos_por_dataset[nm] = campos
    wdata = _find_first(root, "WorkspaceData")
    if wdata is None:
        return out
    for dsd in wdata:
        if _local(dsd.tag) != "DatasetData":
            continue
        nm = _find_first(dsd, "DatasetName")
        dataset = nm.text if nm is not None else None
        campos = campos_por_dataset.get(dataset)
        for rec in dsd.iter():
            if _local(rec.tag) != "Record":
                continue
            valores = _find_first(rec, "Values")
            if valores is None:
                continue
            fila = {"DATASET": dataset}
            for i, v in enumerate(valores):
                campo = campos[i] if campos and i < len(campos) else f"V{i + 1}"
                bytes_el = None
                for ch in v:
                    if _local(ch.tag) == "Bytes":
                        bytes_el = ch
                        break
                if bytes_el is not None:
                    fila["GEOMETRIA_B64"] = (bytes_el.text or "").strip()
                    fila["GEOMETRIA_TIPO"] = v.get(_XSI_TYPE)
                elif v.get(_XSI_TYPE) in ("esri:PolylineN", "esri:PointN"):
                    # geometria normalizada: coordenadas X/Y explicitas en el XML
                    # (PathArray -> PointArray -> PointN; el Extent usa XMin/YMin
                    # y no colisiona con los X/Y de los puntos)
                    puntos = []
                    x_pend = None
                    for ch in v.iter():
                        nombre = _local(ch.tag)
                        if nombre == "X":
                            x_pend = ch
                        elif nombre == "Y" and x_pend is not None:
                            puntos.append([float(x_pend.text), float(ch.text)])
                            x_pend = None
                    if puntos:
                        fila["GEOMETRIA_PUNTOS"] = json.dumps(puntos)
                        fila["GEOMETRIA_TIPO"] = v.get(_XSI_TYPE)
                else:
                    fila[campo] = v.text
            out.append(fila)
    return out


# ------------------------------------------------------- CIM ADMS (referencia)


_NS_PREFIJOS = {
    "http://iec.ch/TC57/2017/CIM-schema-cim17v38#": "cim",
    "http://www.schneider-electric-dms.com/CIM17v38/2020/extension#": "sedms",
    "http://www.w3.org/1999/02/22-rdf-syntax-ns#": "rdf",
}


def _prefijo(tag: str) -> str:
    """Abrevia el tag con su prefijo de namespace (cim:ACLineSegment)."""
    if tag.startswith("{"):
        ns, local = tag[1:].split("}", 1)
        prefijo = _NS_PREFIJOS.get(ns)
        return f"{prefijo}:{local}" if prefijo else local
    return tag


def _parse_cim_rdf(content: bytes):
    """Instancias RDF del XML CIM ADMS: cada hijo directo de rdf:RDF es una instancia."""
    out = []
    profundidad = 0
    obj = None
    for evento, elem in ET.iterparse(io.BytesIO(content), events=("start", "end")):
        if evento == "start":
            profundidad += 1
            if profundidad == 2:
                obj = {
                    "clase": _prefijo(elem.tag),
                    "mrid": elem.get(_RDF_ID) or "",
                    "propiedades": {},
                    "referencias": {},
                }
        else:
            if profundidad == 2 and obj is not None:
                out.append(obj)
                obj = None
            elif profundidad == 3 and obj is not None:
                clave = _prefijo(elem.tag)
                recurso = elem.get(_RDF_RESOURCE)
                if recurso is not None:
                    obj["referencias"][clave] = recurso.lstrip("#")
                else:
                    valor = (elem.text or "").strip()
                    if valor:
                        obj["propiedades"][clave] = valor
            profundidad -= 1
            elem.clear()
    return out


_dominio_schema = ArrayType(
    StructType(
        [
            StructField("dominio", StringType()),
            StructField("campo", StringType()),
            StructField("seccion", StringType()),
            StructField("nombre", StringType()),
            StructField("codigo", StringType()),
        ]
    )
)
_campo_schema = ArrayType(
    StructType(
        [
            StructField("dataset", StringType()),
            StructField("campo", StringType()),
            StructField("orden", IntegerType()),
        ]
    )
)
_registro_schema = ArrayType(MapType(StringType(), StringType()))
_cim_schema = ArrayType(
    StructType(
        [
            StructField("clase", StringType()),
            StructField("mrid", StringType()),
            StructField("propiedades", MapType(StringType(), StringType())),
            StructField("referencias", MapType(StringType(), StringType())),
        ]
    )
)

_udf_gis_dominios = udf(_parse_gis_dominios, returnType=_dominio_schema)
_udf_gis_campos = udf(_parse_gis_campos, returnType=_campo_schema)
_udf_gis_registros = udf(_parse_gis_registros, returnType=_registro_schema)
_udf_cim_rdf = udf(_parse_cim_rdf, returnType=_cim_schema)


@dp.materialized_view(name=f"{SILVER}.gis_dominios")
def gis_dominios():
    src = spark.read.table(f"{BRONZE}.st_xml_gis")
    return (
        src.select(col("path").alias("archivo"), explode(_udf_gis_dominios("content")).alias("d"))
        .select("archivo", "d.dominio", "d.campo", "d.seccion", "d.nombre", "d.codigo")
    )


@dp.materialized_view(name=f"{SILVER}.gis_campos")
def gis_campos():
    src = spark.read.table(f"{BRONZE}.st_xml_gis")
    return (
        src.select(col("path").alias("archivo"), explode(_udf_gis_campos("content")).alias("c"))
        .select("archivo", "c.dataset", "c.campo", "c.orden")
    )


@dp.materialized_view(name=f"{SILVER}.gis_registros")
def gis_registros():
    src = spark.read.table(f"{BRONZE}.st_xml_gis")
    return (
        src.select(col("path").alias("archivo"), explode(_udf_gis_registros("content")).alias("campos"))
        .select("archivo", "campos")
    )


@dp.materialized_view(name=f"{SILVER}.cim_instancias")
def cim_instancias():
    src = spark.read.table(f"{BRONZE}.st_xml_cim_adms")
    return (
        src.select(col("path").alias("archivo"), explode(_udf_cim_rdf("content")).alias("i"))
        .select("archivo", "i.clase", "i.mrid", "i.propiedades", "i.referencias")
    )


@dp.materialized_view(name=f"{SILVER}.conocimiento_parseado")
def conocimiento_parseado():
    src = spark.read.table(f"{BRONZE}.st_conocimiento").filter(col("path").endswith(".pdf"))
    return src.select(
        "path",
        expr("ai_parse_document(content, MAP('version', '2.0'))").alias("parseado"),
    )