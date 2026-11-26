-- Inicialización de Unity Catalog para el proyecto simulador_modelo.
CREATE SCHEMA IF NOT EXISTS workspace.simulador_modelo;
CREATE VOLUME IF NOT EXISTS workspace.simulador_modelo.landing;
CREATE VOLUME IF NOT EXISTS workspace.simulador_modelo.metadata;
CREATE VOLUME IF NOT EXISTS workspace.simulador_modelo.sandbox;
CREATE SCHEMA IF NOT EXISTS workspace.simulador_modelo_bronze;
CREATE SCHEMA IF NOT EXISTS workspace.simulador_modelo_silver;
CREATE SCHEMA IF NOT EXISTS workspace.simulador_modelo_gold;
