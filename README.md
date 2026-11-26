# Simulador Modelo — Databricks

Bundle de Databricks para el proyecto `simulador_modelo`. Prepara el esquema y los volúmenes de Unity Catalog, e incluye un pipeline GIS → CIM/ADMS.

## Configuración

El bundle usa el catálogo existente `workspace` por defecto y el esquema `simulador_modelo`. Puedes cambiar el catálogo mediante la variable `catalog` y el esquema mediante `schema`.

La inicialización crea los esquemas `simulador_modelo`, `simulador_modelo_bronze`, `simulador_modelo_silver` y `simulador_modelo_gold`, además de los volúmenes `landing`, `metadata` y `sandbox` dentro de `workspace.simulador_modelo`.

## Inicialización con notebook

Abre el repositorio en un Databricks Git folder, o importa `src/initialize.py` en tu workspace y ejecútalo con el compute disponible. Los valores predeterminados son:

```python
CATALOG = 'workspace'
PROJECT = 'simulador_modelo'
```

Sube los archivos de origen a `/Volumes/workspace/simulador_modelo/landing/`.

## Bundle CLI

Se requiere un SQL warehouse existente y permisos para crear esquemas y volúmenes:

```bash
databricks bundle validate --var warehouse_id=<SQL_WAREHOUSE_ID>
databricks bundle deploy --var warehouse_id=<SQL_WAREHOUSE_ID>
databricks bundle run initialize --var warehouse_id=<SQL_WAREHOUSE_ID>
```

El job `initialize` ejecuta `src/initialize.sql`. Para el pipeline GIS → CIM/ADMS, despliega y ejecuta el recurso de pipeline definido en `resources/pipeline.yml`.

## Estructura

- `databricks.yml`: configuración del bundle y variables del proyecto.
- `resources/init.yml`: job de inicialización SQL.
- `resources/pipeline.yml`: pipeline GIS → CIM/ADMS.
- `src/initialize.py`: inicialización desde notebook.
- `src/initialize.sql`: inicialización SQL.
- `src/pipelines/gis_cim_adms/transformations/`: transformaciones bronze, silver y gold.
