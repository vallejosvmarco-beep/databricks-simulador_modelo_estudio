"""Capa gold: laboratorio de transformacion XML_GIS -> XML_CIM_ADMS.

- inventario_gis / inventario_cim: inventarios de entidades de ambos modelos.
- cim_adms_generado: instancias CIM generadas desde el snapshot GIS parcial del
  alimentador 0901 (SIGEL_0901_PARCIAL), con el mapeo verificado contra el XML CIM
  de referencia mediante 424 pares segmento GIS<->CIM emparejados por geometria
  exacta:
  - ACLineSegment (PriOH/PriUG/SecOH/SecUG) + WireInfo + PerLengthSequenceImpedance
    + 2 Terminal + DiagramObject + DiagramObjectPoints.
  - ConnectivityNode nombrados por coordenada ('{x}_{y}:CN', convencion de la
    referencia), compartidos entre segmentos con extremos coincidentes y con los
    puntos de conexion de RedElectrica_CNFL_Junctions.
  - Dispositivos de proteccion (regla de CNs compuestos, verificada con 37
    fusibles mono emparejados por GUID estable GIS<->referencia):
    - Fuse por fase ({GUID} mono, {GUID}_{A|B|C} multi) + CompositeSwitch solo
      para multifase, + FUSEUNIT como modelo.
    - Switch -> Disconnector por fase ({GUID}:{OID}_{A|B|C}; ties sin OID:
      {GUID}_{A|B|C}) + CompositeSwitch ({GUID}) + SWITCHUNIT como modelo;
      intertie (Switch con FEEDERID2): DOS CNs '{GUID}_{desc feeder}' (local y
      remoto, ambos en contenedor local), T1->CN local, T2->CN remoto, y el
      segmento primario adyacente conecta su terminal al CN local (regla
      verificada contra la referencia con los 3 ties del parcial).
    - DynamicProtectiveDevice (st2 Breaker 'Recloser', st5 DMSSectionalizer),
      verificado contra la referencia con 7737C2AA/364D75F3/39426737: misma
      regla de intertie que los Switch ties (2 CNs '{GUID}_{desc feeder}',
      T1 al CN local, T2 al remoto, segmento adyacente al CN local) +
      ProtectionEquipment '{GUID}:PE', Location '{GUID}:L' ({NOMBRE}
      ({UBICACION})) y RecloseStage/RelaySettings/Curve del catalogo ADMS
      solo para el Recloser. El registro st1 (subestacion) no tiene
      representacion en la referencia y se excluye.
    - CN compuesto '{seg_mRID}_{disp_GUID}:CN' en cada extremo primario a <=3 m
      de un fusible/switch (convencion de la referencia, 168 CNs verificados).
    - Bitmask de fases verificado: A=4, B=2, C=1 (36/37 fusibles mono).
  - Feeder / Diagram / PSRType a nivel archivo.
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

SILVER = "workspace.administrador_modelo_estudio_silver"
GOLD = "workspace.administrador_modelo_estudio_gold"

# Snapshot GIS fuente de la generacion (landing/XML_GIS/SIGEL_0901_PARCIAL/).
# El generador es por-archivo: cada snapshot produce su propio CIM.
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


# ------------------------------------------------- Generacion de instancias CIM


def _decodificar_polilinea(geometria):
    """Decodifica un esri:PolylineB (base64, polyline shapefile tipo 3) a puntos (x, y)."""
    if not geometria:
        return None
    try:
        raw = base64.b64decode(geometria)
        (tipo,) = struct.unpack_from("<i", raw, 0)
        if tipo != 3:
            return None
        (n_parts,) = struct.unpack_from("<i", raw, 36)
        (n_puntos,) = struct.unpack_from("<i", raw, 40)
        base = 44 + 4 * n_parts
        return [
            {"x": x, "y": y}
            for x, y in (
                struct.unpack_from("<2d", raw, base + 16 * i) for i in range(n_puntos)
            )
        ]
    except Exception:
        return None


_punto_schema = ArrayType(
    StructType([StructField("x", DoubleType()), StructField("y", DoubleType())])
)
_udf_decodificar = udf(_decodificar_polilinea, returnType=_punto_schema)


def _mapa(*pares):
    """Crea un map<string,string> desde pares (clave, Column)."""
    columnas = []
    for clave, valor in pares:
        columnas.extend([lit(clave), valor.cast("string")])
    return create_map(*columnas)


def _geometria(puntos_json, b64):
    """Puntos (x, y) desde geometria normalizada (JSON) o binaria (PolylineB)."""
    if puntos_json:
        try:
            return [
                {"x": float(p[0]), "y": float(p[1])} for p in json.loads(puntos_json)
            ]
        except Exception:
            return None
    return _decodificar_polilinea(b64)


_udf_geometria = udf(_geometria, returnType=_punto_schema)


def _clave_cn(x, y):
    """Clave del ConnectivityNode por coordenada, convencion de la referencia:
    '490455.37619_1100823.1421:CN' (5 decimales, ceros finales recortados)."""
    if x is None or y is None:
        return None
    sx = f"{x:.5f}".rstrip("0").rstrip(".")
    sy = f"{y:.5f}".rstrip("0").rstrip(".")
    return f"{sx}_{sy}:CN"


_udf_clave_cn = udf(_clave_cn, returnType=StringType())


def _normalizar(valor):
    """Recorta ceros finales de los numeros del catalogo SDE, igual que el
    importador de la referencia ('13.000000000000000' -> '13';
    '0.001000000000000' -> '0.001')."""
    if valor is None:
        return None
    s = valor.strip()
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s or "0"


def _correr_decimal(valor, n):
    """Divide por 10^n desplazando el punto decimal, preservando el texto
del catalogo SDE ('0.7516358' -> '0.0007516358'; '16.4' -> '0.0000000164').
"""
    if valor is None or not valor.strip() or n == 0:
        return valor
    s = valor.strip()
    try:
        if float(s) == 0:
            return "0"
    except ValueError:
        return None
    neg = s.startswith("-")
    if neg:
        s = s[1:]
    ent, _, frac = s.partition(".")
    ent = ent or "0"
    todo = ent + frac
    pos = len(ent) - n
    if pos <= 0:
        res = "0." + "0" * (-pos) + todo
    else:
        res = todo[:pos] + "." + todo[pos:]
        if res.endswith("."):
            res = res[:-1]
    return _normalizar(("-" if neg else "") + res)


# Tolerancia (m) para emparejar puntos de Fuse/Switch con extremos de segmentos
# primarios (drift de snapshot verificado: coincidencia exacta o 1-2 m).
TOL_CN_COMPUESTO = 3.0

# Etiquetas PSRType por SUBTYPECD, verificadas contra la referencia por conteos
# exactos (st2=16=Seccion, st5=6=Pedestal).
PSRTYPE_FUSIBLES = {
    "1": "Fusible Expulsion P/Banco Trafo",
    "2": "Fusible Expulsion Aereo C.C. P/ Seccion",
    "5": "Fusible Bayoneta P/Pedestal",
}
PSRTYPE_SWITCH = "Interruptor Seccionador Aereo Apertura S/ Carga-Cuchillas"

# Etiquetas PSRType de DynamicProtectiveDevice por SUBTYPECD, verificadas
# contra la referencia (st2=1 Breaker Recloser, st5=2 DMSSectionalizer).
PSRTYPE_DINAMICOS = {
    "2": "Recloser Trifasico",
    "5": "Seccionalizador Trifasico Electronico",
}


def _fases_de(pd):
    """Letras de fase del bitmask PHASEDESIGNATION (A=4, B=2, C=1; verificado
    cruzando 37 fusibles mono GIS<->referencia por GUID estable)."""
    try:
        p = int(pd) if pd is not None else 0
    except (TypeError, ValueError):
        p = 0
    fases = []
    if p & 4:
        fases.append("A")
    if p & 2:
        fases.append("B")
    if p & 1:
        fases.append("C")
    return fases or ["C"]


_udf_fases = udf(_fases_de, returnType=ArrayType(StringType()))


def _dispositivos(feeder_circuito):
    """Fusibles y switches GIS del snapshot con atributos para el mapeo CIM.

    En switches de interconexion (FEEDERID2 presente) GIS guarda el par de
    feeders en FEEDERID/FEEDERID2 en cualquier orden; el LOCAL es el que
    coincide con el feeder del circuito (`feeder_circuito`, p.ej. '901').
    Verificado: los 3 Switch ties del parcial tienen FEEDERID remoto y
    FEEDERID2 local, mientras que DynamicProtectiveDevice 364D75F3 al reves.
    """
    registros = (
        spark.read.table(f"{SILVER}.gis_registros")
        .filter(col("archivo").endswith(FUENTE_SNAPSHOT))
    )
    return (
        registros.select(
            element_at(col("campos"), "DATASET").alias("dataset"),
            element_at(col("campos"), "SRC_GUID").alias("src_guid"),
            element_at(col("campos"), "SRC_OID").alias("src_oid"),
            element_at(col("campos"), "FACILITYID").alias("facilityid"),
            element_at(col("campos"), "PHASEDESIGNATION").alias("codigo_fase"),
            element_at(col("campos"), "SUBTYPECD").alias("subtype"),
            element_at(col("campos"), "FEEDERID").alias("feederid"),
            element_at(col("campos"), "FEEDERID2").alias("feederid2"),
            element_at(col("campos"), "MAXCONTINUOUSCURRENT").alias("max_i"),
            element_at(col("campos"), "MAXINTERRUPTINGCURRENT").alias("max_int"),
            element_at(col("campos"), "OPERATINGVOLTAGE").alias("op_v"),
            element_at(col("campos"), "NORMALPOSITION_A").alias("np_a"),
            element_at(col("campos"), "NORMALPOSITION_B").alias("np_b"),
            element_at(col("campos"), "NORMALPOSITION_C").alias("np_c"),
            element_at(col("campos"), "GANGOPERATED").alias("gang"),
            element_at(col("campos"), "SYMBOLROTATION").alias("rotacion"),
            _udf_geometria(
                element_at(col("campos"), "GEOMETRIA_PUNTOS"),
                element_at(col("campos"), "GEOMETRIA_B64"),
            ).alias("puntos"),
        )
        .filter(
            col("dataset").isin("Fuse", "Switch")
            & col("src_guid").isNotNull()
            & (size(col("puntos")) >= 1)
        )
        .withColumn("x", element_at(col("puntos"), 1).getField("x"))
        .withColumn("y", element_at(col("puntos"), 1).getField("y"))
        .withColumn("mrid_base", concat(col("src_guid"), lit(":"), col("src_oid")))
        # Switch tie: local = el feeder que coincide con el del circuito.
        .withColumn(
            "es_tie",
            (col("dataset") == "Switch") & col("feederid2").isNotNull(),
        )
        .withColumn(
            "feeder_local_raw",
            when(
                col("es_tie"),
                when(
                    split(col("feederid"), " ").getItem(0) == lit(feeder_circuito),
                    col("feederid"),
                ).otherwise(col("feederid2")),
            ).otherwise(col("feederid")),
        )
        .withColumn(
            "feeder_remoto_raw",
            when(
                col("es_tie"),
                when(
                    split(col("feederid"), " ").getItem(0) == lit(feeder_circuito),
                    col("feederid2"),
                ).otherwise(col("feederid")),
            ),
        )
        .withColumn(
            "cn_intertie_local",
            when(col("es_tie"), concat(col("src_guid"), lit("_"), col("feeder_local_raw"))),
        )
        .withColumn(
            "cn_intertie_remoto",
            when(col("es_tie"), concat(col("src_guid"), lit("_"), col("feeder_remoto_raw"))),
        )
        .withColumn(
            "feeder_mrid",
            lpad(
                split(
                    coalesce(col("feeder_local_raw"), lit(f"{feeder_circuito} x")), " "
                ).getItem(0),
                4,
                "0",
            ),
        )
    )


def _dinamicos(feeder_circuito):
    """DynamicProtectiveDevice GIS del snapshot (st2 Breaker / st5 DMSSectionalizer).

    Mapeo verificado contra la referencia con los 3 registros con
    representacion CIM (7737C2AA, 364D75F3, 39426737), los tres intertie
    (FEEDERID2 presente, en cualquier orden respecto al local). normalOpen
    usa el dominio propio del dataset: NORMALPOSITION_A='0' -> abierto
    (invertido respecto a Switch, donde '2' es abierto). El registro st1
    (98CEFB50, subestacion) no aparece en el XML de referencia y se excluye.
    """
    registros = (
        spark.read.table(f"{SILVER}.gis_registros")
        .filter(col("archivo").endswith(FUENTE_SNAPSHOT))
    )
    return (
        registros.select(
            element_at(col("campos"), "DATASET").alias("dataset"),
            element_at(col("campos"), "SRC_GUID").alias("src_guid"),
            element_at(col("campos"), "SRC_OID").alias("src_oid"),
            element_at(col("campos"), "FACILITYID").alias("facilityid"),
            element_at(col("campos"), "SUBTYPECD").alias("subtype"),
            element_at(col("campos"), "FEEDERID").alias("feederid"),
            element_at(col("campos"), "FEEDERID2").alias("feederid2"),
            element_at(col("campos"), "MAXCONTINUOUSCURRENT").alias("max_i"),
            element_at(col("campos"), "MAXINTERRUPTINGCURRENT").alias("max_int"),
            element_at(col("campos"), "OPERATINGVOLTAGE").alias("op_v"),
            element_at(col("campos"), "NORMALPOSITION_A").alias("np_a"),
            element_at(col("campos"), "MANUFACTURER").alias("manufacturer"),
            element_at(col("campos"), "MODEL").alias("model"),
            element_at(col("campos"), "NOMBRE").alias("nombre"),
            element_at(col("campos"), "UBICACION").alias("ubicacion"),
            element_at(col("campos"), "SYMBOLROTATION").alias("rotacion"),
            _udf_geometria(
                element_at(col("campos"), "GEOMETRIA_PUNTOS"),
                element_at(col("campos"), "GEOMETRIA_B64"),
            ).alias("puntos"),
        )
        .filter(
            (col("dataset") == "DynamicProtectiveDevice")
            & col("subtype").isin("2", "5")
            & col("src_guid").isNotNull()
            & (size(col("puntos")) >= 1)
        )
        .withColumn("x", element_at(col("puntos"), 1).getField("x"))
        .withColumn("y", element_at(col("puntos"), 1).getField("y"))
        # Tie: local = el feeder que coincide con el del circuito (mismo
        # criterio que _dispositivos; 364D75F3 tiene el par invertido).
        .withColumn("es_tie", col("feederid2").isNotNull())
        .withColumn(
            "feeder_local_raw",
            when(
                col("es_tie"),
                when(
                    split(col("feederid"), " ").getItem(0) == lit(feeder_circuito),
                    col("feederid"),
                ).otherwise(col("feederid2")),
            ).otherwise(col("feederid")),
        )
        .withColumn(
            "feeder_remoto_raw",
            when(
                col("es_tie"),
                when(
                    split(col("feederid"), " ").getItem(0) == lit(feeder_circuito),
                    col("feederid2"),
                ).otherwise(col("feederid")),
            ),
        )
        .withColumn(
            "cn_intertie_local",
            when(
                col("es_tie"),
                concat(col("src_guid"), lit("_"), col("feeder_local_raw")),
            ),
        )
        .withColumn(
            "cn_intertie_remoto",
            when(
                col("es_tie"),
                concat(col("src_guid"), lit("_"), col("feeder_remoto_raw")),
            ),
        )
        .withColumn(
            "feeder_mrid",
            lpad(
                split(
                    coalesce(col("feeder_local_raw"), lit(f"{feeder_circuito} x")), " "
                ).getItem(0),
                4,
                "0",
            ),
        )
        .withColumn(
            "psr_nombre",
            when(col("subtype") == "2", lit(PSRTYPE_DINAMICOS["2"])).otherwise(
                lit(PSRTYPE_DINAMICOS["5"])
            ),
        )
    )


def _unidades():
    """FUSEUNIT/SWITCHUNIT: modelo (CATALOGID) por tipo, SRC_OID del padre y fase.

    Enlace verificado: SWITCHUNIT.SWITCHOBJECTID = Switch.SRC_OID (547). El
    codigo de fase de la unidad usa el mismo bitmask (4=A, 2=B, 1=C).
    """
    registros = (
        spark.read.table(f"{SILVER}.gis_registros")
        .filter(col("archivo").endswith(FUENTE_SNAPSHOT))
    )
    bruto = registros.select(
        element_at(col("campos"), "DATASET").alias("dataset"),
        element_at(col("campos"), "CATALOGID").alias("model"),
        element_at(col("campos"), "PHASEDESIGNATION").alias("fase_codigo"),
        coalesce(
            element_at(col("campos"), "FUSEOBJECTID"),
            element_at(col("campos"), "SWITCHOBJECTID"),
        ).alias("oid_padre"),
    ).filter(
        col("dataset").isin("FUSEUNIT", "SWITCHUNIT") & col("oid_padre").isNotNull()
    )
    letra = (
        when(col("fase_codigo") == "4", lit("A"))
        .when(col("fase_codigo") == "2", lit("B"))
        .otherwise(lit("C"))
    )
    return (
        bruto.withColumn("fase", letra)
        .withColumn(
            "tipo",
            when(col("dataset") == "FUSEUNIT", lit("Fuse")).otherwise(lit("Switch")),
        )
        .select("tipo", "oid_padre", "fase", "model")
    )


def _segmentos():
    """Segmentos GIS del snapshot fuente con el mapeo verificado contra la referencia.

    Reglas derivadas de 424 pares GIS<->CIM emparejados por geometria exacta:
    - mRID = {SRC_GUID}:{SRC_OID}  (SRC_GUID es estable entre snapshots; el OID de
      exportacion que usa el ADMS no viaja en el XML GIS, se sustituye por SRC_OID)
    - name = {feature class}:{SRC_OID}
    - PSRType primarios: fase desde PHASEDESIGNATION (7=Tri, 3/5/6=Bi, resto=Mono)
    - PSRType secundarios: SUBTYPECD (4/10=Acometida, 3=Alumbrado, 2=Tri, 1=Mono)
    - WireInfo primarios = EQUIPMENTID; secundarios =
      {AC|AL}_{calibre}_{material}_1000_{TX|PVC|...} (AC=Acometida, AL=Alumbrado,
      TX=TRIPLEX)
    """
    registros = (
        spark.read.table(f"{SILVER}.gis_registros")
        .filter(col("archivo").endswith(FUENTE_SNAPSHOT))
    )
    fases = (
        spark.read.table(f"{SILVER}.gis_dominios")
        .filter(col("archivo").endswith(FUENTE_SNAPSHOT))
        .filter((col("dominio") == "Phase Designation") & (col("seccion") == "workspace"))
        .select(col("codigo").alias("codigo_fase"), col("nombre").alias("nombre_fase"))
        .dropDuplicates(["codigo_fase"])
    )
    es_sec = col("dataset").startswith("Sec")
    # etiqueta de fase (bitmask A=4, B=2, C=1)
    fase_pri = (
        when(col("codigo_fase") == "7", lit(" Trifasica"))
        .when(col("codigo_fase").isin("3", "5", "6"), lit(" Bifasica"))
        .otherwise(lit(" Monofasica"))
    )
    etiqueta_sec = (
        when(col("subtype").isin("4", "10"), lit(" Acometida"))
        .when(col("subtype") == "3", lit(" Alumbrado"))
        .when(col("subtype") == "2", lit(" Trifasica"))
        .when(col("subtype") == "1", lit(" Monofasica"))
        .otherwise(lit(" Acometida"))  # subtipos sin par emparejado (p.ej. SecUG 8)
    )
    prefijo_sec = when(col("subtype") == "3", lit("AL")).otherwise(lit("AC"))
    sufijo_sec = when(col("aislamiento") == "TRIPLEX", lit("TX")).otherwise(
        col("aislamiento")
    )
    return (
        registros.select(
            element_at(col("campos"), "DATASET").alias("dataset"),
            element_at(col("campos"), "OBJECTID").alias("objectid"),
            element_at(col("campos"), "SRC_GUID").alias("src_guid"),
            element_at(col("campos"), "SRC_OID").alias("src_oid"),
            element_at(col("campos"), "EQUIPMENTID").alias("equipmentid"),
            element_at(col("campos"), "MEASUREDLENGTH").alias("longitud"),
            element_at(col("campos"), "FEEDERID").alias("feederid"),
            element_at(col("campos"), "PHASEDESIGNATION").alias("codigo_fase"),
            element_at(col("campos"), "SUBTYPECD").alias("subtype"),
            coalesce(
                element_at(col("campos"), "MATERIAL_FASES"),
                element_at(col("campos"), "MATERIALFASES"),
            ).alias("material_fases"),
            coalesce(
                element_at(col("campos"), "CALIBRE_FASES"),
                element_at(col("campos"), "CALIBREFASES"),
            ).alias("calibre"),
            coalesce(
                element_at(col("campos"), "TIPO_AISLAMIENTO"),
                element_at(col("campos"), "TIPOAISLAMIENTO"),
            ).alias("aislamiento"),
            _udf_geometria(
                element_at(col("campos"), "GEOMETRIA_PUNTOS"),
                element_at(col("campos"), "GEOMETRIA_B64"),
            ).alias("puntos"),
        )
        .filter(
            col("dataset").endswith("ElectricLineSegment")
            & col("src_guid").isNotNull()
            & (size(col("puntos")) >= 2)
        )
        .join(fases, "codigo_fase", "left")
        .withColumn("mrid", concat(col("src_guid"), lit(":"), col("src_oid")))
        .withColumn(
            "nombre_segmento", concat(col("dataset"), lit(":"), col("src_oid"))
        )
        .withColumn(
            "psr_nombre",
            when(es_sec, concat(col("dataset"), etiqueta_sec)).otherwise(
                concat(col("dataset"), fase_pri)
            ),
        )
        .withColumn(
            "wireinfo_nombre",
            when(
                es_sec,
                concat(
                    prefijo_sec,
                    lit("_"),
                    col("calibre"),
                    lit("_"),
                    col("material_fases"),
                    lit("_1000_"),
                    sufijo_sec,
                ),
            ).otherwise(col("equipmentid")),
        )
        .withColumn(
            "material_cim",
            coalesce(
                when(col("material_fases") == "CU", lit("copper")),
                when(col("material_fases").isin("AAC", "AL"), lit("aluminum")),
                when(col("material_fases").isNotNull(), col("material_fases")),
                # GIS sin material: por defecto segun el material embebido en
                # el nombre del conductor. AAC primero: 'CUADRUPLEX' contiene
                # 'CU'. (Prefijo AL_ = Alumbrado, NO aluminio.)
                when(col("wireinfo_nombre").contains("AAC"), lit("aluminum")),
                when(col("wireinfo_nombre").contains("CU"), lit("copper")),
                lit("aluminum"),
            ),
        )
        .withColumn(
            "underground",
            when(col("dataset").endswith("UG"), lit("true")).otherwise(lit("false")),
        )
        .withColumn(
            # Convencion de la referencia (100% de cobertura en los 2210
            # segmentos): UG='Cable', PriOH='Overhead', SecOH='OhCable' (la
            # referencia mezcla OhCable/Overhead en SecOH sin campo GIS
            # derivable; OhCable es el dominante 1055/1902).
            "conductor_type",
            when(col("dataset").endswith("UG"), lit("Cable"))
            .when(col("dataset") == "PriOHElectricLineSegment", lit("Overhead"))
            .otherwise(lit("OhCable")),
        )
        # ratedVoltage por clase (cobertura 100% en la referencia): PriOH=13800
        # (265/265), PriUG=15000 (14/19; 5 tienen 35000, catálogo ADMS),
        # Sec=240 (dominante; expeciones 208/480 del catálogo).
        .withColumn(
            "rated_voltage",
            when(col("dataset") == "PriOHElectricLineSegment", lit("13800"))
            .when(col("dataset") == "PriUGElectricLineSegment", lit("15000"))
            .otherwise(lit("240")),
        )
        .withColumn(
            "feeder_mrid", lpad(split(col("feederid"), " ").getItem(0), 4, "0")
        )
    )


def _instancias_cim():
    """Construye todas las instancias CIM a partir de los registros GIS."""
    seg = _segmentos()
    feeder_circuito = (
        seg.select(split(col("feederid"), " ").getItem(0).alias("token"))
        .filter(col("token").isNotNull())
        .distinct()
        .first()["token"]
    )
    dispositivos = _dispositivos(feeder_circuito)
    dinamicos = _dinamicos(feeder_circuito)
    unidades = _unidades()

    alimentador = (
        seg.select(col("feeder_mrid"), col("feederid"))
        .groupBy("feeder_mrid")
        .agg(min(col("feederid")).alias("feeder_desc"))
        .select(
            lit("cim:Feeder").alias("clase"),
            col("feeder_mrid").alias("mrid"),
            _mapa(
                ("cim:IdentifiedObject.mRID", col("feeder_mrid")),
                ("cim:IdentifiedObject.name", col("feeder_mrid")),
                ("cim:IdentifiedObject.description", col("feeder_desc")),
                ("sedms:Feeder.feederType", lit("Feeder")),
                ("sedms:Feeder.isMaster", lit("True")),
            ).alias("propiedades"),
            _MAPA_VACIO.alias("referencias"),
            lit(None).cast("string").alias("origen_objectid"),
        )
    )

    diagrama = seg.select(
        lit("cim:Diagram").alias("clase"),
        lit("GIS view").alias("mrid"),
        _mapa(
            ("cim:IdentifiedObject.mRID", lit("GIS view")),
            ("cim:IdentifiedObject.name", lit("GIS view")),
            ("sedms:Diagram.type", lit("GIS")),
        ).alias("propiedades"),
        _MAPA_VACIO.alias("referencias"),
        lit(None).cast("string").alias("origen_objectid"),
    ).limit(1)

    # Etiqueta PSRType del dispositivo (Switch fija, Fuse por SUBTYPECD).
    etiqueta_psr_disp = (
        when(col("dataset") == "Switch", lit(PSRTYPE_SWITCH))
        .when(col("subtype") == "2", lit(PSRTYPE_FUSIBLES["2"]))
        .when(col("subtype") == "5", lit(PSRTYPE_FUSIBLES["5"]))
        .otherwise(lit(PSRTYPE_FUSIBLES["1"]))
    )
    etiquetas_psr = (
        seg.select(col("psr_nombre"))
        .union(dispositivos.select(etiqueta_psr_disp.alias("psr_nombre")))
        .union(
            dispositivos.select(
                concat(lit("[Banco] "), etiqueta_psr_disp).alias("psr_nombre")
            )
        )
        .union(dinamicos.select(col("psr_nombre")))
        .union(
            dinamicos.select(
                concat(lit("Proteccion "), col("psr_nombre")).alias("psr_nombre")
            )
        )
        .distinct()
    )
    tipos_psr = (
        etiquetas_psr.select(
            lit("cim:PSRType").alias("clase"),
            col("psr_nombre").alias("mrid"),
            _mapa(
                ("cim:IdentifiedObject.mRID", col("psr_nombre")),
                ("cim:IdentifiedObject.name", col("psr_nombre")),
            ).alias("propiedades"),
            _MAPA_VACIO.alias("referencias"),
            lit(None).cast("string").alias("origen_objectid"),
        )
    )

    # ratedVoltage/conductorType/reducedCapacity/aor/importance: cobertura 100%
    # en los 2210 segmentos de la referencia (valores por clase verificados).
    lineas = seg.select(
        lit("cim:ACLineSegment").alias("clase"),
        col("mrid").alias("mrid"),
        _mapa(
            ("cim:IdentifiedObject.mRID", col("mrid")),
            ("cim:IdentifiedObject.name", col("nombre_segmento")),
            ("cim:IdentifiedObject.description", col("nombre_segmento")),
            ("cim:Conductor.length", round(col("longitud").cast("double"), 3)),
            ("sedms:IdentifiedObject.serviceState", lit("InService")),
            ("sedms:PowerSystemResource.underground", col("underground")),
            ("sedms:Conductor.conductorType", col("conductor_type")),
            ("sedms:ConductingEquipment.ratedVoltage", col("rated_voltage")),
            ("sedms:ACLineSegment.reducedCapacity", lit("100")),
            ("sedms:IdentifiedObject.aor", lit("SAAD")),
            ("sedms:ConductingEquipment.importance", lit("Important")),
        ).alias("propiedades"),
        _mapa(
            ("cim:PowerSystemResource.PSRType", col("psr_nombre")),
            ("cim:PowerSystemResource.AssetDatasheet", concat(col("src_guid"), lit(":WI"))),
            ("cim:ACLineSegment.PerLengthImpedance", concat(col("src_guid"), lit(":PLI"))),
            ("cim:Equipment.Feeder", col("feeder_mrid")),
            ("cim:Equipment.EquipmentContainer", col("feeder_mrid")),
        ).alias("referencias"),
        col("objectid").alias("origen_objectid"),
    )

    # ---- Catalogo de conductores (valores electricos de WI/PLI) ----
    # r/x/r0/x0/bch/b0ch/gmr/ratedCurrent no estan en el GIS: provienen del
    # catalogo SDE (silver.catalogo_conductores). Regla verificada contra la
    # referencia al 99.65% (12,078/12,120 checks): fila = (EQUIPMENTID,
    # Pri->MT|Sec->BT x OH->AEREO|UG->SUBT) con fallback AEREO<->SUBT;
    # r/x/r0/x0 = R/X/R0/X0/1000; bch/b0ch = BCH/B0CH/1e9 solo filas MT_SUBT;
    # filas aereas: x=0, r0=0, bch=0, sin x0/b0ch; WI: gmr y ratedCurrent
    # siempre, rDC20=R/1000 solo aereo. Nombres ausentes del catalogo quedan
    # sin valores (gap documentado: 12 nombres AC_ con sufijos _1000_ de
    # cuadriplex/desnudo).
    catalogo = {}
    for r in spark.table(f"{SILVER}.catalogo_conductores").collect():
        catalogo.setdefault((r["equipmentid"], r["fuente"]), r.asDict())

    def _fila_catalogo(nombre, dataset):
        if not nombre:
            return None
        nivel = "MT" if dataset.startswith("Pri") else "BT"
        tipo = "SUBT" if dataset.endswith("UG") else "AEREO"
        fila = catalogo.get((nombre, f"{nivel}_{tipo}"))
        if fila is None:
            fila = catalogo.get(
                (nombre, f"{nivel}_{'AEREO' if tipo == 'SUBT' else 'SUBT'}")
            )
        return fila

    filas_cat = []
    for r in seg.select("wireinfo_nombre", "dataset").distinct().collect():
        f = _fila_catalogo(r["wireinfo_nombre"], r["dataset"])
        if f is None:
            continue
        aereo = f["fuente"].endswith("AEREO")
        es_mt_subt = f["fuente"] == "MT_SUBT"
        filas_cat.append(
            (
                r["wireinfo_nombre"],
                r["dataset"],
                _normalizar(f["gmr"]),  # WireInfo.gmr
                _normalizar(f["ratedcurrent"]),  # WireInfo.ratedCurrent
                _correr_decimal(f["r"], 3) if aereo else None,  # WireInfo.rDC20
                _correr_decimal(f["r"], 3),  # PLI r
                "0" if aereo else _correr_decimal(f["x"], 3),  # PLI x
                "0" if aereo else _correr_decimal(f["r0"], 3),  # PLI r0
                None if aereo else _correr_decimal(f["x0"], 3),  # PLI x0
                "0" if aereo else (
                    _correr_decimal(f["bch"], 9) if es_mt_subt else None
                ),
                None if (aereo or not es_mt_subt) else _correr_decimal(
                    f["b0ch"], 9
                ),
                "true",
            )
        )
    df_cat = spark.createDataFrame(
        filas_cat,
        schema="wireinfo_nombre string, dataset string, cat_gmr string, "
        "cat_rated_current string, cat_rdc20 string, pli_r string, "
        "pli_x string, pli_r0 string, pli_x0 string, pli_bch string, "
        "pli_b0ch string, pli_neutral string",
    )
    seg_cat = seg.join(df_cat, on=["wireinfo_nombre", "dataset"], how="left")

    # WireInfo por GUID ('{GUID}:WI', dedup; convencion de la referencia):
    # los segmentos que comparten GUID comparten WI y PLI.
    wireinfo = (
        seg_cat.select(
            "src_guid",
            "wireinfo_nombre",
            "material_cim",
            "cat_gmr",
            "cat_rated_current",
            "cat_rdc20",
        )
        .dropDuplicates(["src_guid"])
        .select(
            lit("cim:WireInfo").alias("clase"),
            concat(col("src_guid"), lit(":WI")).alias("mrid"),
            _mapa(
                ("cim:IdentifiedObject.mRID", concat(col("src_guid"), lit(":WI"))),
                ("cim:IdentifiedObject.name", col("wireinfo_nombre")),
                ("cim:WireInfo.material", col("material_cim")),
                ("cim:WireInfo.gmr", col("cat_gmr")),
                ("cim:WireInfo.ratedCurrent", col("cat_rated_current")),
                ("cim:WireInfo.rDC20", col("cat_rdc20")),
            ).alias("propiedades"),
            _MAPA_VACIO.alias("referencias"),
            lit(None).cast("string").alias("origen_objectid"),
        )
    )

    # PLI por GUID ('{GUID}:PLI') con valores del catalogo; name = mRID
    # (convencion de la referencia). WireAssemblyInfo solo para segmentos
    # aereos con nombre 1F/2F/3F sin sufijo de cable (_1000_/_600_): regla
    # verificada en la referencia (169/169 PriOH, 59 SecOH con nombre de
    # conductor desnudo, 0 en UG y en cables con designacion).
    # Cableado (WireAssemblyInfo) — regla derivada de la referencia:
    #  - OH con nombre 1F/2F/3F de conductor DESNUDO (sin designador de
    #    cable _15_/_35_/_500_/_1000_/_600_): WAI con WirePhaseInfo y
    #    WirePosition por fase (Pri desnudo + Sec desnudo, 228 en ref).
    #  - OH con nombre AC_/AL_ ... _DESNUDO (acometida aerea desnuda): WAI
    #    SIN WPI/WSP (ensamble vacio, 49 en ref). Los _TX/_PVC/_XLP/
    #    _CUADRUPLEX/_600_ no llevan WAI (regla dominante 147-420 vs 2-3
    #    excepciones inconsistentes de la propia referencia).
    es_oh = ~col("dataset").endswith("UG")
    wai_posiciones = (
        es_oh
        & col("wireinfo_nombre").rlike("^[123]F_")
        & ~col("wireinfo_nombre").contains("_1000_")
        & ~col("wireinfo_nombre").contains("_600_")
        & ~col("wireinfo_nombre").contains("_15_")
        & ~col("wireinfo_nombre").contains("_35_")
        & ~col("wireinfo_nombre").contains("_500_")
    )
    wai_vacio = (
        es_oh
        & (
            col("wireinfo_nombre").startswith("AC_")
            | col("wireinfo_nombre").startswith("AL_")
        )
        & col("wireinfo_nombre").contains("_DESNUDO")
    )
    tiene_wai = wai_posiciones | wai_vacio
    impedancias = (
        seg_cat.select(
            "src_guid",
            "wireinfo_nombre",
            "dataset",
            "pli_r",
            "pli_x",
            "pli_r0",
            "pli_x0",
            "pli_bch",
            "pli_b0ch",
            "pli_neutral",
        )
        .withColumn("wai", when(tiene_wai, concat(col("src_guid"), lit(":PLI:WS"))))
        .dropDuplicates(["src_guid"])
        .select(
            lit("cim:PerLengthSequenceImpedance").alias("clase"),
            concat(col("src_guid"), lit(":PLI")).alias("mrid"),
            _mapa(
                ("cim:IdentifiedObject.mRID", concat(col("src_guid"), lit(":PLI"))),
                ("cim:IdentifiedObject.name", concat(col("src_guid"), lit(":PLI"))),
                ("cim:PerLengthSequenceImpedance.r", col("pli_r")),
                ("cim:PerLengthSequenceImpedance.x", col("pli_x")),
                ("cim:PerLengthSequenceImpedance.r0", col("pli_r0")),
                ("cim:PerLengthSequenceImpedance.x0", col("pli_x0")),
                ("cim:PerLengthSequenceImpedance.bch", col("pli_bch")),
                ("cim:PerLengthSequenceImpedance.b0ch", col("pli_b0ch")),
                # neutral es una extension Schneider (sedms), NO del esquema
                # CIM: emitirlo como cim: rompe la validacion de CIMTool.
                ("sedms:PerLengthSequenceImpedance.neutral", col("pli_neutral")),
            ).alias("propiedades"),
            _mapa(
                ("cim:PerLengthLineParameter.WireAssemblyInfo", col("wai")),
            ).alias("referencias"),
            lit(None).cast("string").alias("origen_objectid"),
        )
    )

    # WireAssemblyInfo/WirePhaseInfo/WirePosition para los PLI con cableado
    # (una instancia por fase; 389/389 posiciones verificadas contra la
    # referencia): 3F: A=(-1,0) B=(0,0) C=(1,0) h=11.1; 2F: A=-1, C=1, B=-1
    # con C o 1 con A, h=11.1; 1F PriOH: (0,0) h=11.7; 1F SecOH: (0,0.2)
    # h=6.7 (textos exactos de la referencia).
    # WirePhaseInfo/WirePosition solo para los WAI con posiciones (los
    # ensambles vacios AC_/AL_._DESNUDO no llevan WPI/WSP).
    ensambles_fases = (
        seg.filter(wai_posiciones)
        .select(
            "src_guid",
            "wireinfo_nombre",
            "dataset",
            explode(_udf_fases(col("codigo_fase"))).alias("fase"),
        )
        .distinct()
        .groupBy("src_guid")
        .agg(
            min("wireinfo_nombre").alias("wireinfo_nombre"),
            min("dataset").alias("dataset"),
            collect_set("fase").alias("fases"),
        )
    )
    ensambles = (
        seg.filter(tiene_wai)
        .select("src_guid")
        .distinct()
        .select(
            lit("cim:WireAssemblyInfo").alias("clase"),
            concat(col("src_guid"), lit(":PLI:WS")).alias("mrid"),
            _mapa(
                ("cim:IdentifiedObject.mRID", concat(col("src_guid"), lit(":PLI:WS"))),
                ("cim:IdentifiedObject.name", concat(col("src_guid"), lit(":PLI:WS"))),
            ).alias("propiedades"),
            _MAPA_VACIO.alias("referencias"),
            lit(None).cast("string").alias("origen_objectid"),
        )
    )
    es_pri_wai = col("dataset").startswith("Pri")
    una_fase = size(col("fases")) == 1
    # Posiciones por fase, tabla completa verificada contra la referencia:
    # una sola fase: x=0, y=0 (Sec 0.2), h=11.7 (Sec 6.7); multifase:
    # A=-1, C=1, B=0 si ABC / +1 si AB / -1 si BC, y=0, h=11.1 (textos
    # exactos de la referencia).
    x_wai = (
        when(una_fase, lit("0"))
        .when(col("fase") == "A", lit("-1"))
        .when(col("fase") == "C", lit("1"))
        .when(size(col("fases")) == 3, lit("0"))
        .when(array_contains(col("fases"), "A"), lit("1"))
        .otherwise(lit("-1"))
    )
    y_wai = (
        when(una_fase & ~es_pri_wai, lit("0.20000000000000001"))
        .otherwise(lit("0"))
    )
    h_wai = (
        when(
            una_fase,
            when(es_pri_wai, lit("11.699999999999999")).otherwise(
                lit("6.7000000000000002")
            ),
        ).otherwise(lit("11.1"))
    )
    fases_ensamble = (
        ensambles_fases.select(
            "src_guid", "fases", explode(col("fases")).alias("fase")
        ).select(
            lit("cim:WirePhaseInfo").alias("clase"),
            concat(col("src_guid"), lit(":PLI:WS:WPI:"), col("fase")).alias("mrid"),
            _mapa(
                (
                    "cim:IdentifiedObject.mRID",
                    concat(col("src_guid"), lit(":PLI:WS:WPI:"), col("fase")),
                ),
                (
                    "cim:IdentifiedObject.name",
                    concat(col("src_guid"), lit(":PLI:WS:WPI:"), col("fase")),
                ),
                ("cim:WirePhaseInfo.phaseInfo", col("fase")),
            ).alias("propiedades"),
            _mapa(
                (
                    "cim:WirePhaseInfo.WireAssemblyInfo",
                    concat(col("src_guid"), lit(":PLI:WS")),
                ),
                (
                    "cim:WirePhaseInfo.WirePosition",
                    concat(col("src_guid"), lit(":PLI:WSP:"), col("fase")),
                ),
            ).alias("referencias"),
            lit(None).cast("string").alias("origen_objectid"),
        )
    )
    posiciones_ensamble = (
        ensambles_fases.select(
            "src_guid",
            "wireinfo_nombre",
            "dataset",
            "fases",
            explode(col("fases")).alias("fase"),
        ).select(
            lit("cim:WirePosition").alias("clase"),
            concat(col("src_guid"), lit(":PLI:WSP:"), col("fase")).alias("mrid"),
            _mapa(
                (
                    "cim:IdentifiedObject.mRID",
                    concat(col("src_guid"), lit(":PLI:WSP:"), col("fase")),
                ),
                (
                    "cim:IdentifiedObject.name",
                    concat(col("src_guid"), lit(":PLI:WSP:"), col("fase")),
                ),
                ("cim:WirePosition.xCoord", x_wai),
                ("cim:WirePosition.yCoord", y_wai),
                ("sedms:WirePosition.height", h_wai),
            ).alias("propiedades"),
            _MAPA_VACIO.alias("referencias"),
            lit(None).cast("string").alias("origen_objectid"),
        )
    )

    # ---- Regla de CNs compuestos (dispositivos de proteccion) ----
    # Conectividad resuelta en el driver (pocas filas): cada extremo primario a
    # <=3 m de un fusible/switch usa el CN compuesto '{seg_mRID}_{disp_GUID}:CN'
    # (convencion de la referencia; ese CN une el terminal del segmento con el
    # terminal del dispositivo).
    lista_disp = [
        (
            r["src_guid"],
            r["es_tie"],
            r["cn_intertie_local"],
            r["cn_intertie_remoto"],
            r["x"],
            r["y"],
        )
        for r in dispositivos.collect()
    ]
    # Los DynamicProtectiveDevice ties siguen la misma regla de CNs intertie
    # (verificado: 3 terminales de segmentos adyacentes conectan al CN local
    # en la referencia, p.ej. {8611D095}:1365857:T1 -> {7737C2AA}_901...).
    lista_disp.extend(
        (
            r["src_guid"],
            r["es_tie"],
            r["cn_intertie_local"],
            r["cn_intertie_remoto"],
            r["x"],
            r["y"],
        )
        for r in dinamicos.collect()
    )
    # Punto de cabecera del alimentador: registro DynamicProtectiveDevice de
    # subestacion (st1, el vinculado por CircuitSource; unico registro del
    # snapshot). El extremo de segmento primario en ese punto usa el CN
    # 'SP_{feeder}' (stitchingInfo 'FH') en lugar del CN por coordenada:
    # convencion exacta de la referencia (SP_0901, contenedor 0901; solo el
    # T2 del segmento cabecera lo referencia, ningun dispositivo).
    fila_st1 = (
        spark.read.table(f"{SILVER}.gis_registros")
        .filter(col("archivo").endswith(FUENTE_SNAPSHOT))
        .filter(element_at(col("campos"), "DATASET") == "DynamicProtectiveDevice")
        .filter(element_at(col("campos"), "SUBTYPECD") == "1")
        .select(
            _udf_geometria(
                element_at(col("campos"), "GEOMETRIA_PUNTOS"),
                element_at(col("campos"), "GEOMETRIA_B64"),
            ).alias("punto")
        )
        .filter(size(col("punto")) >= 1)
        .limit(1)
        .collect()
    )
    # zfill (str puro): lpad() devolveria un Column de Spark, no serializable
    # dentro del closure del UDF _cn_extremo.
    feeder_head = feeder_circuito.zfill(4)
    punto_st1 = (
        (fila_st1[0]["punto"][0]["x"], fila_st1[0]["punto"][0]["y"])
        if fila_st1
        else None
    )
    endpoints_pri = []
    for r in (
        seg.filter(col("dataset").startswith("Pri")).select("mrid", "puntos").collect()
    ):
        pts = r["puntos"] or []
        if len(pts) >= 2:
            endpoints_pri.append((r["mrid"], pts[0]["x"], pts[0]["y"]))
            endpoints_pri.append((r["mrid"], pts[-1]["x"], pts[-1]["y"]))

    disp_conexion = {}
    for mrid_seg, x, y in endpoints_pri:
        # El extremo de cabecera (punto st1) usa 'SP_{feeder}' y NO se asigna
        # a dispositivos: en la referencia ningun terminal de dispositivo
        # apunta a SP_0901 (solo el T2 del segmento cabecera).
        if punto_st1 is not None and (
            (x - punto_st1[0]) ** 2 + (y - punto_st1[1]) ** 2
            <= TOL_CN_COMPUESTO ** 2
        ):
            continue
        # El extremo pertenece a su dispositivo MAS CERCANO (<=3 m, ties
        # incluidos). Si el mas cercano es un tie, su CN es el intertie y no
        # genera compuesto: coherente con _cn_extremo (caso verificado:
        # cluster 2B02E414/364D75F3, donde el switch no-tie a 0 m del extremo
        # del segmento 50942 gana al DYNPROT tie a 2.48 m).
        mejor, mejor_d, mejor_es_tie = None, TOL_CN_COMPUESTO ** 2, False
        for guid, es_tie, cn_local, cn_remoto, dx, dy in lista_disp:
            d = (dx - x) ** 2 + (dy - y) ** 2
            if d <= mejor_d:
                mejor, mejor_d, mejor_es_tie = guid, d, es_tie
        if mejor is None or mejor_es_tie:
            continue
        cn = f"{mrid_seg}_{mejor}:CN"
        disp_conexion.setdefault(mejor, []).append((mejor_d, cn))
    for guid in disp_conexion:
        disp_conexion[guid].sort()

    # No-tie: T1 conecta el segmento mas cercano, T2 el segundo. Tie: T1 al CN
    # intertie del feeder local, T2 al del remoto (convencion fija; la
    # referencia tambien presenta el orden invertido en algunos ties).
    terminales_disp = []
    for guid, es_tie, cn_local, cn_remoto, dx, dy in lista_disp:
        if es_tie:
            terminales_disp.append((guid, cn_local, cn_remoto))
            continue
        cercanos = disp_conexion.get(guid, [])
        cn1 = cercanos[0][1] if cercanos else None
        cn2 = cercanos[1][1] if len(cercanos) > 1 else cn1
        terminales_disp.append((guid, cn1, cn2))

    df_conex = spark.createDataFrame(
        terminales_disp, schema="src_guid string, cn1 string, cn2 string"
    )

    def _cn_extremo(mrid_seg, x, y, es_primario):
        if x is None or y is None:
            return None
        if es_primario:
            # CN de cabecera 'SP_{feeder}' (stitchingInfo FH) en el punto de
            # la subestacion (st1): convencion de la referencia.
            if punto_st1 is not None and (
                (x - punto_st1[0]) ** 2 + (y - punto_st1[1]) ** 2
                <= TOL_CN_COMPUESTO ** 2
            ):
                return f"SP_{feeder_head}"
            # CN del dispositivo MAS CERCANO (<=3 m): tie -> CN intertie
            # local; no-tie -> CN compuesto. La misma regla que asigna los
            # extremos a dispositivos garantiza que todo compuesto
            # referenciado por un terminal de dispositivo exista tambien
            # como CN de extremo (sin referencias colgantes).
            mejor, mejor_d = None, TOL_CN_COMPUESTO ** 2
            mejor_tie = None
            for guid, es_tie, cn_local, cn_remoto, dx, dy in lista_disp:
                d = (dx - x) ** 2 + (dy - y) ** 2
                if d <= mejor_d:
                    mejor, mejor_d = guid, d
                    mejor_tie = cn_local if es_tie else None
            if mejor_tie is not None:
                return mejor_tie
            if mejor is not None:
                return f"{mrid_seg}_{mejor}:CN"
        return _clave_cn(x, y)

    udf_cn_extremo = udf(_cn_extremo, returnType=StringType())

    def _cerca_dispositivo(x, y):
        if x is None or y is None:
            return False
        for guid, es_tie, cn_local, cn_remoto, dx, dy in lista_disp:
            if (dx - x) ** 2 + (dy - y) ** 2 <= TOL_CN_COMPUESTO ** 2:
                return True
        return False

    udf_cerca_dispositivo = udf(_cerca_dispositivo, returnType=BooleanType())

    # Claves de CN de cada extremo del segmento: compuesto si el extremo
    # primario conecta un dispositivo; por coordenada en el resto.
    seg_cn = seg.select(
        "mrid",
        "objectid",
        "nombre_fase",
        udf_cn_extremo(
            col("mrid"),
            element_at(col("puntos"), 1).getField("x"),
            element_at(col("puntos"), 1).getField("y"),
            col("dataset").startswith("Pri"),
        ).alias("cn1"),
        udf_cn_extremo(
            col("mrid"),
            element_at(col("puntos"), -1).getField("x"),
            element_at(col("puntos"), -1).getField("y"),
            col("dataset").startswith("Pri"),
        ).alias("cn2"),
    )

    def terminal(sufijo, secuencia, columna_cn):
        return seg_cn.select(
            lit("cim:Terminal").alias("clase"),
            concat(col("mrid"), lit(f":{sufijo}")).alias("mrid"),
            _mapa(
                ("cim:IdentifiedObject.mRID", concat(col("mrid"), lit(f":{sufijo}"))),
                ("cim:IdentifiedObject.name", concat(col("mrid"), lit(f":{sufijo}"))),
                ("cim:ACDCTerminal.sequenceNumber", lit(str(secuencia))),
                ("cim:Terminal.phases", col("nombre_fase")),
            ).alias("propiedades"),
            _mapa(
                ("cim:Terminal.ConductingEquipment", col("mrid")),
                ("cim:Terminal.ConnectivityNode", col(columna_cn)),
            ).alias("referencias"),
            col("objectid").alias("origen_objectid"),
        )

    claves_segmentos = (
        seg_cn.select(col("cn1").alias("clave"))
        .union(seg_cn.select(col("cn2").alias("clave")))
        .filter(col("clave").isNotNull())
    )
    claves_junctions = (
        spark.read.table(f"{SILVER}.gis_registros")
        .filter(col("archivo").endswith(FUENTE_SNAPSHOT))
        .filter(element_at(col("campos"), "DATASET") == "RedElectrica_CNFL_Junctions")
        .select(
            _udf_geometria(
                element_at(col("campos"), "GEOMETRIA_PUNTOS"),
                element_at(col("campos"), "GEOMETRIA_B64"),
            ).alias("punto")
        )
        .filter(col("punto").isNotNull())
        .withColumn("x", element_at(col("punto"), 1).getField("x"))
        .withColumn("y", element_at(col("punto"), 1).getField("y"))
        # junctions en puntos de dispositivo: su CN es el compuesto, no coordenada
        .filter(~udf_cerca_dispositivo(col("x"), col("y")))
        .select(_udf_clave_cn(col("x"), col("y")).alias("clave"))
        .filter(col("clave").isNotNull())
    )

    # Dos CNs intertie por tie: '{GUID}_{desc feeder local}' y
    # '{GUID}_{desc feeder remoto}' (ambos con contenedor el feeder local,
    # el remoto no se instancia — convencion de la referencia).
    intertiedades = []
    for guid, es_tie, cn_local, cn_remoto, dx, dy in lista_disp:
        if es_tie:
            intertiedades.extend([cn_local, cn_remoto])
    claves_intertie = (
        spark.createDataFrame([(c,) for c in intertiedades], schema="clave string")
        if intertiedades
        else spark.createDataFrame([], schema="clave string")
    )
    nodos = (
        claves_segmentos.union(claves_junctions)
        .union(claves_intertie)
        .distinct()
        .crossJoin(seg.select("feeder_mrid").distinct())
        .select(
            lit("cim:ConnectivityNode").alias("clase"),
            col("clave").alias("mrid"),
            _mapa(
                ("cim:IdentifiedObject.mRID", col("clave")),
                ("cim:IdentifiedObject.name", col("clave")),
                ("sedms:ConnectivityNode.nodeType", lit("ConnectivityNode")),
                # CN de cabecera del alimentador (SP_{feeder}): stitchingInfo
                # 'FH' (convencion exacta de la referencia, SP_0901).
                (
                    "sedms:ConnectivityNode.stitchingInfo",
                    when(col("clave").startswith("SP_"), lit("FH")),
                ),
            ).alias("propiedades"),
            _mapa(
                ("cim:ConnectivityNode.ConnectivityNodeContainer", col("feeder_mrid")),
            ).alias("referencias"),
            lit(None).cast("string").alias("origen_objectid"),
        )
    )

    # ---- Instancias de dispositivos (por fase) ----
    disp_f = (
        dispositivos.withColumn("fase", explode(_udf_fases(col("codigo_fase"))))
        .join(
            unidades.select(
                col("tipo"),
                col("oid_padre"),
                col("fase").alias("fase_unidad"),
                col("model"),
            ),
            on=(col("dataset") == col("tipo"))
            & (col("src_oid") == col("oid_padre"))
            & (col("fase") == col("fase_unidad")),
            how="left",
        )
        .join(df_conex, on="src_guid", how="left")
    )

    multifase = size(_udf_fases(col("codigo_fase"))) > 1
    mrid_fusible = when(multifase, concat(col("src_guid"), lit("_"), col("fase"))).otherwise(
        col("src_guid")
    )
    mrid_dispositivo = (
        when(col("dataset") == "Fuse", mrid_fusible)
        .when(col("es_tie"), concat(col("src_guid"), lit("_"), col("fase")))
        .otherwise(concat(col("mrid_base"), lit("_"), col("fase")))
    )
    pos_fase = (
        when(col("fase") == "A", col("np_a"))
        .when(col("fase") == "B", col("np_b"))
        .otherwise(col("np_c"))
    )
    abierto = pos_fase == "2"
    rated_voltage = when(col("op_v") == "380", lit("34500")).otherwise(lit("13800"))
    psr_fusible = (
        when(col("subtype") == "2", lit(PSRTYPE_FUSIBLES["2"]))
        .when(col("subtype") == "5", lit(PSRTYPE_FUSIBLES["5"]))
        .otherwise(lit(PSRTYPE_FUSIBLES["1"]))
    )

    fusibles = disp_f.filter(col("dataset") == "Fuse").select(
        lit("cim:Fuse").alias("clase"),
        mrid_fusible.alias("mrid"),
        _mapa(
            ("cim:IdentifiedObject.mRID", mrid_fusible),
            (
                "cim:IdentifiedObject.name",
                concat(
                    when(
                        col("facilityid").isNotNull() & (col("facilityid") != "0"),
                        col("facilityid"),
                    ).otherwise(concat(lit("Fuse:"), col("src_oid"))),
                    lit(" [Fase "),
                    col("fase"),
                    lit("]"),
                ),
            ),
            ("cim:IdentifiedObject.description", concat(lit("Fuse:"), col("src_oid"))),
            ("cim:Switch.ratedCurrent", coalesce(col("max_i"), lit("200"))),
            ("cim:Switch.normalOpen", when(abierto, lit("true")).otherwise(lit("false"))),
            ("sedms:Fuse.fuseType", lit("FT_T")),
            ("sedms:Fuse.breakingCapacity", col("max_int")),
            ("sedms:Switch.feederID1", col("feeder_mrid")),
            ("sedms:ConductingEquipment.ratedVoltage", rated_voltage),
            ("sedms:Equipment.model", col("model")),
            ("sedms:Switch.isolating", lit("true")),
            ("sedms:PowerSystemResource.underground", lit("false")),
            ("sedms:IdentifiedObject.serviceState", lit("InService")),
            ("sedms:IdentifiedObject.aor", lit("SAAD")),
            ("sedms:ConductingEquipment.importance", lit("Important")),
            ("sedms:Switch.extendedStatus", when(abierto, lit("Open")).otherwise(lit("Closed"))),
        ).alias("propiedades"),
        _mapa(
            ("cim:PowerSystemResource.PSRType", psr_fusible),
            ("cim:Switch.CompositeSwitch", when(multifase, col("src_guid"))),
            ("cim:Equipment.EquipmentContainer", col("feeder_mrid")),
            ("cim:Equipment.Feeder", col("feeder_mrid")),
        ).alias("referencias"),
        col("src_oid").alias("origen_objectid"),
    )

    disconnectores = disp_f.filter(col("dataset") == "Switch").select(
        lit("cim:Disconnector").alias("clase"),
        mrid_dispositivo.alias("mrid"),
        _mapa(
            ("cim:IdentifiedObject.mRID", mrid_dispositivo),
            (
                "cim:IdentifiedObject.name",
                concat(col("facilityid"), lit(" [Fase "), col("fase"), lit("]")),
            ),
            ("cim:IdentifiedObject.description", concat(lit("Switch:"), col("src_oid"))),
            ("cim:Switch.ratedCurrent", coalesce(col("max_i"), lit("600"))),
            ("cim:Switch.normalOpen", when(abierto, lit("true")).otherwise(lit("false"))),
            ("sedms:Disconnector.shortTermCurrent", lit("12000")),
            ("sedms:Disconnector.breakingCurrent", lit("0")),
            ("sedms:ConductingEquipment.ratedVoltage", rated_voltage),
            ("sedms:Equipment.model", col("model")),
            ("sedms:Switch.isolating", lit("true")),
            ("sedms:PowerSystemResource.underground", lit("false")),
            ("sedms:IdentifiedObject.serviceState", lit("InService")),
            ("sedms:IdentifiedObject.aor", lit("SAAD")),
            ("sedms:ConductingEquipment.importance", lit("Important")),
            ("sedms:Switch.extendedStatus", when(abierto, lit("Open")).otherwise(lit("Closed"))),
            ("sedms:Switch.feederID1", col("feeder_mrid")),
            (
                "sedms:Switch.feederID2",
                when(
                    col("es_tie"),
                    lpad(split(col("feeder_remoto_raw"), " ").getItem(0), 4, "0"),
                ),
            ),
            (
                "sedms:Switch.connectedFeeder",
                when(
                    col("es_tie"),
                    lpad(split(col("feeder_remoto_raw"), " ").getItem(0), 4, "0"),
                ),
            ),
        ).alias("propiedades"),
        _mapa(
            ("cim:PowerSystemResource.PSRType", lit(PSRTYPE_SWITCH)),
            ("cim:Switch.CompositeSwitch", col("src_guid")),
            ("cim:Equipment.EquipmentContainer", col("feeder_mrid")),
            ("cim:Equipment.Feeder", col("feeder_mrid")),
        ).alias("referencias"),
        col("src_oid").alias("origen_objectid"),
    )

    # CompositeSwitch: todos los switches + solo fusibles multifase (regla
    # verificada: 31 multifase GIS = 31 composites de fusible en la referencia).
    # Estructura verificada: name bajo sedms:IdentifiedObject.name (facilityid,
    # nulo si no hay), PSRType como PROPIEDAD '[Banco] {etiqueta}', categoria
    # desde GANGOPERATED (todos NonGangOperated en GIS y referencia).
    composites = (
        dispositivos.filter(
            (col("dataset") == "Switch") | (size(_udf_fases(col("codigo_fase"))) > 1)
        ).select(
            lit("cim:CompositeSwitch").alias("clase"),
            col("src_guid").alias("mrid"),
            _mapa(
                ("cim:IdentifiedObject.mRID", col("src_guid")),
                (
                    "sedms:IdentifiedObject.name",
                    when(
                        col("facilityid").isNotNull() & (col("facilityid") != "0"),
                        col("facilityid"),
                    ),
                ),
                (
                    "cim:IdentifiedObject.description",
                    concat(col("dataset"), lit(":"), col("src_oid")),
                ),
                ("sedms:PowerSystemResource.PSRType", concat(lit("[Banco] "), etiqueta_psr_disp)),
                ("sedms:IdentifiedObject.aor", lit("SAAD")),
                ("sedms:PowerSystemResource.underground", lit("false")),
                (
                    "sedms:CompositeSwitch.compositeSwitchCategory",
                    when(col("gang") == "Y", lit("GangOperated")).otherwise(
                        lit("NonGangOperated")
                    ),
                ),
            ).alias("propiedades"),
            _mapa(
                ("cim:Equipment.EquipmentContainer", col("feeder_mrid")),
                ("sedms:Equipment.Feeder", col("feeder_mrid")),
            ).alias("referencias"),
            col("src_oid").alias("origen_objectid"),
        )
    )

    def terminal_dispositivo(sufijo, secuencia, columna_cn):
        return disp_f.select(
            lit("cim:Terminal").alias("clase"),
            concat(mrid_dispositivo, lit(f":{sufijo}")).alias("mrid"),
            _mapa(
                ("cim:IdentifiedObject.mRID", concat(mrid_dispositivo, lit(f":{sufijo}"))),
                ("cim:IdentifiedObject.name", concat(mrid_dispositivo, lit(f":{sufijo}"))),
                ("cim:ACDCTerminal.sequenceNumber", lit(str(secuencia))),
                ("cim:Terminal.phases", col("fase")),
            ).alias("propiedades"),
            _mapa(
                ("cim:Terminal.ConductingEquipment", mrid_dispositivo),
                ("cim:Terminal.ConnectivityNode", col(columna_cn)),
            ).alias("referencias"),
            col("src_oid").alias("origen_objectid"),
        )

    objetos_diagrama_disp = dispositivos.select(
        lit("cim:DiagramObject").alias("clase"),
        concat(col("src_guid"), lit(":DO")).alias("mrid"),
        _mapa(
            ("cim:IdentifiedObject.mRID", concat(col("src_guid"), lit(":DO"))),
            ("cim:DiagramObject.rotation", col("rotacion")),
            ("sedms:DiagramObject.scaleFactor", lit("1.5")),
        ).alias("propiedades"),
        _mapa(
            ("cim:DiagramObject.Diagram", lit("GIS view")),
            ("cim:DiagramObject.IdentifiedObject", col("src_guid")),
        ).alias("referencias"),
        col("src_oid").alias("origen_objectid"),
    )

    puntos_diagrama_disp = dispositivos.select(
        lit("cim:DiagramObjectPoint").alias("clase"),
        concat(col("src_guid"), lit(":DOP:PP0")).alias("mrid"),
        _mapa(
            ("cim:DiagramObjectPoint.sequenceNumber", lit("0")),
            ("cim:DiagramObjectPoint.xPosition", col("x")),
            ("cim:DiagramObjectPoint.yPosition", col("y")),
        ).alias("propiedades"),
        _mapa(
            (
                "cim:DiagramObjectPoint.DiagramObject",
                concat(col("src_guid"), lit(":DO")),
            ),
        ).alias("referencias"),
        col("src_oid").alias("origen_objectid"),
    )

    # ---- DynamicProtectiveDevice (Breaker st2 / DMSSectionalizer st5) ----
    # Prefijos cim/sedms reproducidos de los XML crudos de la referencia
    # (7737C2AA y 39426737); el 364D75F3 usa el esquema espejado en la propia
    # referencia y se normaliza al esquema mayoritario verificado.
    abierto_dyn = col("np_a") == "0"  # dominio propio: 0=Abierto, 1=Cerrado
    rated_voltage_dyn = when(col("op_v") == "380", lit("34500")).otherwise(
        lit("13800")
    )
    feeder_remoto_dyn = lpad(
        split(col("feeder_remoto_raw"), " ").getItem(0), 4, "0"
    )

    breakers = (
        dinamicos.filter(col("subtype") == "2")
        .select(
            lit("cim:Breaker").alias("clase"),
            col("src_guid").alias("mrid"),
            _mapa(
                ("cim:IdentifiedObject.mRID", col("src_guid")),
                ("cim:IdentifiedObject.name", col("facilityid")),
                (
                    "cim:IdentifiedObject.description",
                    concat(lit("DynamicProtectiveDevice:"), col("src_oid")),
                ),
                ("sedms:IdentifiedObject.aor", lit("SAAD")),
                ("sedms:PowerSystemResource.underground", lit("false")),
                ("sedms:ConductingEquipment.importance", lit("Important")),
                ("sedms:ConductingEquipment.ratedVoltage", rated_voltage_dyn),
                ("sedms:Switch.feederID1", col("feeder_mrid")),
                ("sedms:Switch.feederID2", when(col("es_tie"), feeder_remoto_dyn)),
                ("sedms:Switch.connectedFeeder", when(col("es_tie"), feeder_remoto_dyn)),
                ("sedms:Switch.isolating", lit("false")),
                (
                    "cim:Switch.normalOpen",
                    when(abierto_dyn, lit("true")).otherwise(lit("false")),
                ),
                ("cim:Switch.ratedCurrent", coalesce(col("max_i"), lit("200"))),
                ("cim:ProtectedSwitch.breakingCapacity", col("max_int")),
                ("sedms:Breaker.subType", lit("Recloser")),
                ("sedms:IdentifiedObject.serviceState", lit("InService")),
            ).alias("propiedades"),
            _mapa(
                ("cim:PowerSystemResource.PSRType", col("psr_nombre")),
                (
                    "cim:PowerSystemResource.Location",
                    concat(col("src_guid"), lit(":L")),
                ),
                ("cim:Equipment.Feeder", col("feeder_mrid")),
                ("cim:Equipment.EquipmentContainer", col("feeder_mrid")),
            ).alias("referencias"),
            col("src_oid").alias("origen_objectid"),
        )
    )

    seccionadores = (
        dinamicos.filter(col("subtype") == "5")
        .select(
            lit("sedms:DMSSectionalizer").alias("clase"),
            col("src_guid").alias("mrid"),
            _mapa(
                (
                    "cim:IdentifiedObject.description",
                    concat(lit("DynamicProtectiveDevice:"), col("src_oid")),
                ),
                ("cim:IdentifiedObject.mRID", col("src_guid")),
                ("sedms:IdentifiedObject.name", col("facilityid")),
                (
                    "sedms:Equipment.manufacturer",
                    when(col("manufacturer").isNotNull(), col("manufacturer")),
                ),
                ("sedms:Equipment.model", when(col("model").isNotNull(), col("model"))),
                ("sedms:PowerSystemResource.underground", lit("false")),
                ("sedms:ConductingEquipment.importance", lit("Important")),
                ("sedms:ConductingEquipment.ratedVoltage", rated_voltage_dyn),
                (
                    "cim:Switch.normalOpen",
                    when(abierto_dyn, lit("true")).otherwise(lit("false")),
                ),
                (
                    "cim:Switch.extendedStatus",
                    when(abierto_dyn, lit("Open")).otherwise(lit("Closed")),
                ),
                ("sedms:Switch.feederID1", col("feeder_mrid")),
                ("sedms:Switch.feederID2", when(col("es_tie"), feeder_remoto_dyn)),
                ("sedms:Switch.connectedFeeder", when(col("es_tie"), feeder_remoto_dyn)),
                ("sedms:Switch.ratedCurrent", coalesce(col("max_i"), lit("200"))),
                ("cim:ProtectedSwitch.breakingCapacity", col("max_int")),
                ("sedms:Switch.isolating", lit("false")),
                ("sedms:IdentifiedObject.aor", lit("SAAD")),
                ("sedms:IdentifiedObject.serviceState", lit("InService")),
            ).alias("propiedades"),
            _mapa(
                ("cim:PowerSystemResource.PSRType", col("psr_nombre")),
                (
                    "cim:PowerSystemResource.Location",
                    concat(col("src_guid"), lit(":L")),
                ),
                ("sedms:Equipment.Feeder", col("feeder_mrid")),
                ("cim:Equipment.EquipmentContainer", col("feeder_mrid")),
            ).alias("referencias"),
            col("src_oid").alias("origen_objectid"),
        )
    )

    ubicaciones_dyn = dinamicos.select(
        lit("cim:Location").alias("clase"),
        concat(col("src_guid"), lit(":L")).alias("mrid"),
        _mapa(
            ("cim:IdentifiedObject.mRID", concat(col("src_guid"), lit(":L"))),
            ("cim:IdentifiedObject.name", concat(col("src_guid"), lit(":L"))),
            (
                "cim:Location.direction",
                concat(col("nombre"), lit(" ("), col("ubicacion"), lit(")")),
            ),
        ).alias("propiedades"),
        _MAPA_VACIO.alias("referencias"),
        col("src_oid").alias("origen_objectid"),
    )

    equipos_proteccion = dinamicos.select(
        lit("cim:ProtectionEquipment").alias("clase"),
        concat(col("src_guid"), lit(":PE")).alias("mrid"),
        _mapa(
            ("cim:IdentifiedObject.mRID", concat(col("src_guid"), lit(":PE"))),
            ("cim:IdentifiedObject.name", concat(lit("PE-"), col("facilityid"))),
            ("sedms:ProtectionEquipment.purpose", lit("Multifunctional")),
            ("sedms:ProtectionEquipment.reclosing", lit("false")),
            ("sedms:IdentifiedObject.aor", lit("SAAD")),
            ("sedms:PowerSystemResource.underground", lit("false")),
        ).alias("propiedades"),
        _mapa(
            ("cim:Equipment.Feeder", col("feeder_mrid")),
            ("cim:Equipment.EquipmentContainer", col("feeder_mrid")),
            ("sedms:ProtectionEquipment.ProtectedSwitches", col("src_guid")),
            (
                "cim:PowerSystemResource.PSRType",
                concat(lit("Proteccion "), col("psr_nombre")),
            ),
        ).alias("referencias"),
        col("src_oid").alias("origen_objectid"),
    )

    # Etapas de reconexion del Recloser (st2): valores del catalogo ADMS
    # verificados en la referencia (7737C2AA: JG/JGG/J0); no viajan en el GIS.
    etapas = spark.createDataFrame(
        [
            ("JG", "1", "true", "ANSI EI", "240", "0.20000000298023224"),
            ("JGG", "2", "false", "T.Def.", "1800", "0"),
            ("J0", "3", "false", "ANSI EI", "240", "0.20000000298023224"),
        ],
        schema="etapa string, zona string, rapida string, curva string, "
        "limite string, retardo string",
    )
    etapas_dyn = (
        dinamicos.filter(col("subtype") == "2")
        .select("src_guid", "facilityid")
        .crossJoin(etapas)
    )

    etapas_reconexion = etapas_dyn.select(
        lit("sedms:RecloseStage").alias("clase"),
        concat(col("src_guid"), lit(":PE:"), col("etapa")).alias("mrid"),
        _mapa(
            (
                "cim:IdentifiedObject.name",
                concat(lit("PE-"), col("facilityid"), lit("-"), col("etapa")),
            ),
            (
                "cim:IdentifiedObject.mRID",
                concat(col("src_guid"), lit(":PE:"), col("etapa")),
            ),
            ("sedms:RelayStage.directable", lit("false")),
            ("sedms:RelayStage.stageType", col("etapa")),
            ("sedms:RelayStage.zone", col("zona")),
            ("sedms:RecloseStage.recloseDelay", lit("0")),
            ("sedms:RecloseStage.recloseTypeFast", col("rapida")),
        ).alias("propiedades"),
        _mapa(
            (
                "sedms:RelayStage.ProtectionEquipment",
                concat(col("src_guid"), lit(":PE")),
            ),
        ).alias("referencias"),
        lit(None).cast("string").alias("origen_objectid"),
    )

    ajustes_rele = etapas_dyn.select(
        lit("sedms:RelaySettings").alias("clase"),
        concat(col("src_guid"), lit(":PE:"), col("etapa"), lit(":SET")).alias("mrid"),
        _mapa(
            (
                "cim:IdentifiedObject.name",
                concat(
                    lit("PE-"), col("facilityid"), lit("-"), col("etapa"), lit("-SET")
                ),
            ),
            (
                "cim:IdentifiedObject.mRID",
                concat(col("src_guid"), lit(":PE:"), col("etapa"), lit(":SET")),
            ),
            ("sedms:RelaySettings.characteristic", lit("Custom")),
            ("sedms:RelaySettings.directed", lit("Undirected")),
            ("sedms:RelaySettings.index", lit("1")),
            ("sedms:RelaySettings.limit", col("limite")),
            ("sedms:RelaySettings.timeDelay", col("retardo")),
            ("sedms:RelaySettings.purpose", lit("Unspecified")),
            ("sedms:RelaySettings.reachAngle", lit("0")),
        ).alias("propiedades"),
        _mapa(
            ("sedms:RelaySettings.RelayCurve", col("curva")),
            (
                "sedms:RelaySettings.RelayStage",
                concat(col("src_guid"), lit(":PE:"), col("etapa")),
            ),
        ).alias("referencias"),
        lit(None).cast("string").alias("origen_objectid"),
    )

    curvas = (
        etapas_dyn.select(col("curva").alias("nombre"))
        .distinct()
        .select(
            lit("sedms:Curve").alias("clase"),
            col("nombre").alias("mrid"),
            _mapa(
                ("cim:IdentifiedObject.mRID", col("nombre")),
                ("cim:IdentifiedObject.name", col("nombre")),
            ).alias("propiedades"),
            _MAPA_VACIO.alias("referencias"),
            lit(None).cast("string").alias("origen_objectid"),
        )
    )

    # Terminal por dispositivo (no por fase): T1 al CN intertie local, T2 al
    # remoto, phases='ABC' (convencion de la referencia, XML crudo verificado).
    def terminal_dinamico(sufijo, secuencia, columna_cn):
        return dinamicos.select(
            lit("cim:Terminal").alias("clase"),
            concat(col("src_guid"), lit(f":{sufijo}")).alias("mrid"),
            _mapa(
                (
                    "cim:IdentifiedObject.mRID",
                    concat(col("src_guid"), lit(f":{sufijo}")),
                ),
                (
                    "cim:IdentifiedObject.name",
                    concat(col("src_guid"), lit(f":{sufijo}")),
                ),
                ("cim:ACDCTerminal.sequenceNumber", lit(str(secuencia))),
                ("cim:Terminal.phases", lit("ABC")),
            ).alias("propiedades"),
            _mapa(
                ("cim:Terminal.ConductingEquipment", col("src_guid")),
                ("cim:Terminal.ConnectivityNode", col(columna_cn)),
            ).alias("referencias"),
            col("src_oid").alias("origen_objectid"),
        )

    objetos_diagrama_dyn = dinamicos.select(
        lit("cim:DiagramObject").alias("clase"),
        concat(col("src_guid"), lit(":DO")).alias("mrid"),
        _mapa(
            # mRID ':D' (no ':DO'), rotacion GIS y scaleFactor 2.0: convencion
            # de la referencia para DynamicProtectiveDevice.
            ("cim:IdentifiedObject.mRID", concat(col("src_guid"), lit(":D"))),
            ("cim:DiagramObject.rotation", col("rotacion")),
            ("sedms:DiagramObject.scaleFactor", lit("2.0")),
        ).alias("propiedades"),
        _mapa(
            ("cim:DiagramObject.Diagram", lit("GIS view")),
            ("cim:DiagramObject.IdentifiedObject", col("src_guid")),
        ).alias("referencias"),
        col("src_oid").alias("origen_objectid"),
    )

    puntos_diagrama_dyn = dinamicos.select(
        lit("cim:DiagramObjectPoint").alias("clase"),
        concat(col("src_guid"), lit(":DOP:PP0")).alias("mrid"),
        _mapa(
            ("cim:DiagramObjectPoint.sequenceNumber", lit("0")),
            ("cim:DiagramObjectPoint.xPosition", col("x")),
            ("cim:DiagramObjectPoint.yPosition", col("y")),
        ).alias("propiedades"),
        _mapa(
            (
                "cim:DiagramObjectPoint.DiagramObject",
                concat(col("src_guid"), lit(":DO")),
            ),
        ).alias("referencias"),
        col("src_oid").alias("origen_objectid"),
    )

    # DO de segmento: sin name (la referencia solo tiene mRID/rotation/scale).
    objetos_diagrama = seg.select(
        lit("cim:DiagramObject").alias("clase"),
        concat(col("mrid"), lit(":DO")).alias("mrid"),
        _mapa(
            ("cim:IdentifiedObject.mRID", concat(col("mrid"), lit(":DO"))),
            ("cim:DiagramObject.rotation", lit("0")),
            ("sedms:DiagramObject.scaleFactor", lit("0.1")),
        ).alias("propiedades"),
        _mapa(
            ("cim:DiagramObject.Diagram", lit("GIS view")),
            ("cim:DiagramObject.IdentifiedObject", col("mrid")),
        ).alias("referencias"),
        col("objectid").alias("origen_objectid"),
    )

    # DOP de segmento: mRID '{seg}:DOP:PP{n}' y solo seq/x/y (sin mRID como
    # propiedad), convencion exacta de la referencia.
    puntos_diagrama = (
        seg.select(
            col("mrid"),
            col("objectid"),
            posexplode(col("puntos")).alias("secuencia", "punto"),
        )
        .select(
            lit("cim:DiagramObjectPoint").alias("clase"),
            concat(col("mrid"), lit(":DOP:PP"), col("secuencia")).alias("mrid"),
            _mapa(
                ("cim:DiagramObjectPoint.sequenceNumber", col("secuencia")),
                ("cim:DiagramObjectPoint.xPosition", col("punto.x")),
                ("cim:DiagramObjectPoint.yPosition", col("punto.y")),
            ).alias("propiedades"),
            _mapa(
                ("cim:DiagramObjectPoint.DiagramObject", concat(col("mrid"), lit(":DO"))),
            ).alias("referencias"),
            col("objectid").alias("origen_objectid"),
        )
    )

    return reduce(
        lambda a, b: a.unionByName(b),
        [
            alimentador,
            diagrama,
            tipos_psr,
            lineas,
            wireinfo,
            impedancias,
            ensambles,
            fases_ensamble,
            posiciones_ensamble,
            fusibles,
            disconnectores,
            composites,
            breakers,
            seccionadores,
            ubicaciones_dyn,
            equipos_proteccion,
            etapas_reconexion,
            ajustes_rele,
            curvas,
            terminal_dinamico("T1", 1, "cn_intertie_local"),
            terminal_dinamico("T2", 2, "cn_intertie_remoto"),
            objetos_diagrama_dyn,
            puntos_diagrama_dyn,
            terminal("T1", 1, "cn1"),
            terminal("T2", 2, "cn2"),
            terminal_dispositivo("T1", 1, "cn1"),
            terminal_dispositivo("T2", 2, "cn2"),
            nodos,
            objetos_diagrama,
            objetos_diagrama_disp,
            puntos_diagrama,
            puntos_diagrama_disp,
        ],
    )


@dp.materialized_view(name=f"{GOLD}.cim_adms_generado")
def cim_adms_generado():
    """Instancias CIM generadas desde los registros GIS (laboratorio GIS -> CIM)."""
    return _instancias_cim()