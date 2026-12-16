from __future__ import annotations

from contextlib import contextmanager

import psycopg2

from pipeline.config import DB_URI


@contextmanager
def connection():
    conn = psycopg2.connect(DB_URI)
    try:
        yield conn
    finally:
        conn.close()


SCHEMA_SQL = """
CREATE SCHEMA IF NOT EXISTS bronze;
CREATE SCHEMA IF NOT EXISTS silver;
CREATE SCHEMA IF NOT EXISTS gold;

CREATE TABLE IF NOT EXISTS bronze.arquivo_fonte (
    id BIGSERIAL PRIMARY KEY,
    competencia CHAR(6) NOT NULL,
    nome_arquivo TEXT NOT NULL,
    url_origem TEXT NOT NULL,
    caminho_local TEXT NOT NULL,
    checksum_sha256 CHAR(64) NOT NULL,
    tamanho_bytes BIGINT NOT NULL CHECK (tamanho_bytes > 0),
    ingerido_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processado_silver_em TIMESTAMPTZ,
    total_registros BIGINT,
    UNIQUE (competencia, checksum_sha256)
);

CREATE INDEX IF NOT EXISTS ix_bronze_competencia
    ON bronze.arquivo_fonte (competencia, ingerido_em DESC);

CREATE TABLE IF NOT EXISTS silver.internacao (
    competencia CHAR(6) NOT NULL,
    n_aih VARCHAR(20) NOT NULL,
    municipio_mov VARCHAR(6) NOT NULL,
    cnes VARCHAR(7) NOT NULL,
    data_internacao DATE,
    data_saida DATE,
    dias_permanencia INTEGER NOT NULL,
    morte BOOLEAN NOT NULL,
    valor_total NUMERIC(16, 2) NOT NULL,
    checksum_fonte CHAR(64) NOT NULL,
    carregado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (competencia, n_aih)
);

CREATE INDEX IF NOT EXISTS ix_silver_dimensoes
    ON silver.internacao (competencia, municipio_mov, cnes);

CREATE TABLE IF NOT EXISTS gold.indicadores_hospitalares (
    competencia CHAR(6) NOT NULL,
    municipio_mov VARCHAR(6) NOT NULL,
    cnes VARCHAR(7) NOT NULL,
    quantidade_aih BIGINT NOT NULL,
    media_permanencia NUMERIC(12, 2) NOT NULL,
    obitos BIGINT NOT NULL,
    mortalidade_hospitalar_pct NUMERIC(8, 4) NOT NULL,
    valor_total NUMERIC(18, 2) NOT NULL,
    valor_medio_aih NUMERIC(18, 2) NOT NULL,
    checksum_fonte CHAR(64) NOT NULL,
    publicado_em TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (competencia, municipio_mov, cnes)
);

CREATE OR REPLACE VIEW gold.vw_indicadores_powerbi AS
SELECT
    competencia,
    municipio_mov,
    cnes,
    quantidade_aih,
    media_permanencia,
    obitos,
    mortalidade_hospitalar_pct,
    valor_total,
    valor_medio_aih,
    publicado_em
FROM gold.indicadores_hospitalares;
"""


def initialize_database() -> None:
    with connection() as conn, conn.cursor() as cur:
        cur.execute(SCHEMA_SQL)
        conn.commit()

