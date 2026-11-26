-- Replace placeholders using the deployment script before running this SQL.
-- This file is a reference SQL template; use src/initialize.py in a notebook
-- if SQL task variable substitution is unavailable.
CREATE SCHEMA IF NOT EXISTS workspace.administrador_modelo_estudio;
CREATE VOLUME IF NOT EXISTS workspace.administrador_modelo_estudio.landing;
CREATE VOLUME IF NOT EXISTS workspace.administrador_modelo_estudio.metadata;
CREATE VOLUME IF NOT EXISTS workspace.administrador_modelo_estudio.sandbox;
CREATE SCHEMA IF NOT EXISTS workspace.administrador_modelo_estudio_bronze;
CREATE SCHEMA IF NOT EXISTS workspace.administrador_modelo_estudio_silver;
CREATE SCHEMA IF NOT EXISTS workspace.administrador_modelo_estudio_gold;
