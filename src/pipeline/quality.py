from __future__ import annotations

from decimal import Decimal


class DataQualityError(RuntimeError):
    """Falha que impede a publicação de dados inconsistentes."""


def validate_silver(cur, competencia: str) -> dict[str, int]:
    cur.execute(
        """
        SELECT
            COUNT(*) AS total,
            COUNT(*) FILTER (WHERE n_aih = '') AS aih_vazia,
            COUNT(*) FILTER (WHERE municipio_mov = '' OR cnes = '') AS dimensao_vazia,
            COUNT(*) FILTER (WHERE dias_permanencia < 0 OR dias_permanencia > 3650) AS permanencia_invalida,
            COUNT(*) FILTER (WHERE valor_total < 0) AS valor_invalido,
            COUNT(*) FILTER (WHERE data_saida IS NOT NULL AND data_internacao IS NOT NULL
                             AND data_saida < data_internacao) AS data_invalida
        FROM silver.internacao
        WHERE competencia = %s
        """,
        (competencia,),
    )
    row = cur.fetchone()
    metrics = {
        "total": row[0],
        "aih_vazia": row[1],
        "dimensao_vazia": row[2],
        "permanencia_invalida": row[3],
        "valor_invalido": row[4],
        "data_invalida": row[5],
    }
    if metrics["total"] == 0 or any(value for key, value in metrics.items() if key != "total"):
        raise DataQualityError(f"Qualidade Silver reprovada em {competencia}: {metrics}")
    return metrics


def validate_gold(cur, competencia: str) -> dict[str, object]:
    cur.execute(
        """
        SELECT COUNT(*), COALESCE(SUM(quantidade_aih), 0),
               COALESCE(SUM(obitos), 0), COALESCE(SUM(valor_total), 0),
               COUNT(*) FILTER (
                   WHERE quantidade_aih <= 0
                      OR mortalidade_hospitalar_pct < 0
                      OR mortalidade_hospitalar_pct > 100
                      OR media_permanencia < 0
                      OR valor_total < 0
               )
        FROM gold.indicadores_hospitalares
        WHERE competencia = %s
        """,
        (competencia,),
    )
    gold_groups, gold_count, gold_deaths, gold_value, invalid = cur.fetchone()
    cur.execute(
        """
        SELECT COUNT(*), COUNT(*) FILTER (WHERE morte), COALESCE(SUM(valor_total), 0)
        FROM silver.internacao WHERE competencia = %s
        """,
        (competencia,),
    )
    silver_count, silver_deaths, silver_value = cur.fetchone()
    metrics = {
        "grupos_gold": gold_groups,
        "aih_gold": gold_count,
        "aih_silver": silver_count,
        "obitos_gold": gold_deaths,
        "obitos_silver": silver_deaths,
        "valor_gold": str(gold_value),
        "valor_silver": str(silver_value),
        "linhas_invalidas": invalid,
    }
    if (
        gold_groups == 0
        or invalid
        or gold_count != silver_count
        or gold_deaths != silver_deaths
        or abs(Decimal(gold_value) - Decimal(silver_value)) > Decimal("0.01")
    ):
        raise DataQualityError(f"Qualidade Gold reprovada em {competencia}: {metrics}")
    return metrics

