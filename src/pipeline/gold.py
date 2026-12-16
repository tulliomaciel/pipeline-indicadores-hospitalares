from __future__ import annotations

import logging

from pipeline.db import connection
from pipeline.quality import validate_gold, validate_silver

LOGGER = logging.getLogger(__name__)


def publish_competencia(competencia: str) -> dict[str, object]:
    """Publica a partição Gold somente após validações e dentro de uma transação."""
    with connection() as conn, conn.cursor() as cur:
        silver_metrics = validate_silver(cur, competencia)
        cur.execute(
            "SELECT COUNT(DISTINCT checksum_fonte), MIN(checksum_fonte) "
            "FROM silver.internacao WHERE competencia=%s",
            (competencia,),
        )
        checksum_count, checksum = cur.fetchone()
        if checksum_count != 1:
            raise RuntimeError(
                f"A partição Silver {competencia} possui {checksum_count} checksums."
            )

        cur.execute("DELETE FROM gold.indicadores_hospitalares WHERE competencia=%s", (competencia,))
        cur.execute(
            """
            INSERT INTO gold.indicadores_hospitalares (
                competencia, municipio_mov, cnes, quantidade_aih,
                media_permanencia, obitos, mortalidade_hospitalar_pct,
                valor_total, valor_medio_aih, checksum_fonte
            )
            SELECT
                competencia,
                municipio_mov,
                cnes,
                COUNT(*) AS quantidade_aih,
                ROUND(AVG(dias_permanencia)::numeric, 2) AS media_permanencia,
                COUNT(*) FILTER (WHERE morte) AS obitos,
                ROUND(100.0 * COUNT(*) FILTER (WHERE morte) / COUNT(*), 4),
                ROUND(SUM(valor_total), 2),
                ROUND(AVG(valor_total), 2),
                %s
            FROM silver.internacao
            WHERE competencia = %s
            GROUP BY competencia, municipio_mov, cnes
            """,
            (checksum, competencia),
        )
        gold_metrics = validate_gold(cur, competencia)
        conn.commit()

    LOGGER.info("Gold %s publicada e reconciliada: %s", competencia, gold_metrics)
    return {
        "competencia": competencia,
        "silver": silver_metrics,
        "gold": gold_metrics,
    }

