from __future__ import annotations

import logging
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path

import datasus_dbc
from dbfread import DBF
from psycopg2.extras import execute_values

from pipeline.config import TEMP_DIR
from pipeline.db import connection
from pipeline.quality import validate_silver

LOGGER = logging.getLogger(__name__)

INSERT_SQL = """
INSERT INTO silver.internacao (
    competencia, n_aih, municipio_mov, cnes, data_internacao, data_saida,
    dias_permanencia, morte, valor_total, checksum_fonte
) VALUES %s
ON CONFLICT (competencia, n_aih) DO UPDATE SET
    municipio_mov = EXCLUDED.municipio_mov,
    cnes = EXCLUDED.cnes,
    data_internacao = EXCLUDED.data_internacao,
    data_saida = EXCLUDED.data_saida,
    dias_permanencia = EXCLUDED.dias_permanencia,
    morte = EXCLUDED.morte,
    valor_total = EXCLUDED.valor_total,
    checksum_fonte = EXCLUDED.checksum_fonte,
    carregado_em = NOW()
"""


def _text(value: object) -> str:
    return "" if value is None else str(value).strip()


def _integer(value: object) -> int:
    text = _text(value)
    return int(Decimal(text)) if text else 0


def _decimal(value: object) -> Decimal:
    text = _text(value).replace(",", ".")
    try:
        return Decimal(text or "0").quantize(Decimal("0.01"))
    except InvalidOperation as exc:
        raise ValueError(f"Valor monetário inválido: {value!r}") from exc


def _date(value: object) -> date | None:
    if value in (None, ""):
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    text = _text(value)
    for fmt in ("%Y%m%d", "%d%m%Y"):
        try:
            return datetime.strptime(text, fmt).date()
        except ValueError:
            pass
    raise ValueError(f"Data inválida: {value!r}")


def normalize_record(record: dict[str, object], competencia: str, checksum: str) -> tuple:
    source_competencia = f"{_text(record.get('ANO_CMPT'))}{_text(record.get('MES_CMPT')).zfill(2)}"
    if source_competencia != competencia:
        raise ValueError(
            f"Competência do registro ({source_competencia}) difere do arquivo ({competencia})."
        )
    n_aih = _text(record.get("N_AIH"))
    if not n_aih:
        raise ValueError("Registro sem N_AIH.")
    return (
        competencia,
        n_aih,
        _text(record.get("MUNIC_MOV")),
        _text(record.get("CNES")),
        _date(record.get("DT_INTER")),
        _date(record.get("DT_SAIDA")),
        _integer(record.get("DIAS_PERM")),
        _text(record.get("MORTE")) == "1",
        _decimal(record.get("VAL_TOT")),
        checksum,
    )


def process_manifest(manifest: dict[str, object], force: bool = False) -> dict[str, object]:
    competencia = str(manifest["competencia"])
    checksum = str(manifest["checksum"])
    source_id = int(manifest["source_id"])
    source_path = Path(str(manifest["caminho_local"]))

    with connection() as conn, conn.cursor() as cur:
        cur.execute(
            "SELECT COUNT(*) FROM silver.internacao WHERE competencia=%s AND checksum_fonte=%s",
            (competencia, checksum),
        )
        current_count = cur.fetchone()[0]
        if current_count and not force:
            LOGGER.info("Silver %s já corresponde ao checksum %s; etapa idempotente.", competencia, checksum)
            return {"competencia": competencia, "status": "inalterado", "registros": current_count}

    TEMP_DIR.mkdir(parents=True, exist_ok=True)
    dbf_path = TEMP_DIR / f"{checksum}.dbf"
    datasus_dbc.decompress(str(source_path), str(dbf_path))

    try:
        with connection() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM silver.internacao WHERE competencia = %s", (competencia,))
            batch: list[tuple] = []
            seen: set[str] = set()
            duplicates = 0
            total_read = 0
            for record in DBF(
                str(dbf_path),
                load=False,
                encoding="latin1",
                char_decode_errors="ignore",
            ):
                total_read += 1
                row = normalize_record(record, competencia, checksum)
                n_aih = row[1]
                if n_aih in seen:
                    duplicates += 1
                    continue
                seen.add(n_aih)
                batch.append(row)
                if len(batch) >= 5000:
                    execute_values(cur, INSERT_SQL, batch, page_size=5000)
                    batch.clear()
            if batch:
                execute_values(cur, INSERT_SQL, batch, page_size=5000)

            metrics = validate_silver(cur, competencia)
            cur.execute(
                """
                UPDATE bronze.arquivo_fonte
                SET processado_silver_em = NOW(), total_registros = %s
                WHERE id = %s
                """,
                (metrics["total"], source_id),
            )
            conn.commit()
        LOGGER.info(
            "Silver %s publicada: lidos=%s, gravados=%s, duplicados=%s",
            competencia,
            total_read,
            metrics["total"],
            duplicates,
        )
        return {
            "competencia": competencia,
            "status": "processado",
            "registros": metrics["total"],
            "duplicados_descartados": duplicates,
        }
    finally:
        dbf_path.unlink(missing_ok=True)

