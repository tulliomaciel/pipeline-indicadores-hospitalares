from decimal import Decimal

import pytest

from pipeline.db import connection, initialize_database
from pipeline.quality import DataQualityError, validate_silver


@pytest.mark.integration
def test_quality_gate_bloqueia_valor_negativo_sem_publicar():
    initialize_database()
    competencia = "209901"
    with connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO silver.internacao (
                competencia, n_aih, municipio_mov, cnes, dias_permanencia,
                morte, valor_total, checksum_fonte
            ) VALUES (%s, 'TESTE-INVALIDO', '530010', '0000000', 1, false, %s, %s)
            ON CONFLICT (competencia, n_aih) DO UPDATE SET valor_total=EXCLUDED.valor_total
            """,
            (competencia, Decimal("-1.00"), "0" * 64),
        )
        with pytest.raises(DataQualityError):
            validate_silver(cur, competencia)
        conn.rollback()

    with connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM gold.indicadores_hospitalares WHERE competencia=%s", (competencia,))
        assert cur.fetchone()[0] == 0

