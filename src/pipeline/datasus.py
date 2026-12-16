from __future__ import annotations

import hashlib
import logging
import os
import tempfile
import zipfile
from datetime import datetime, timezone
from pathlib import Path

import requests

from pipeline.config import (
    BRONZE_DIR,
    CATALOG_ENDPOINT,
    DOWNLOAD_ENDPOINT,
    HTTP_TIMEOUT,
    TEMP_DIR,
)
from pipeline.db import connection

LOGGER = logging.getLogger(__name__)


def _catalog_payload(competencia: str) -> list[tuple[str, str]]:
    ano, mes = competencia[:4], competencia[4:]
    return [
        ("tipo_arquivo[]", "RD"),
        ("modalidade[]", "1"),
        ("fonte[]", "SIHSUS"),
        ("ano[]", ano),
        ("mes[]", mes),
        ("uf[]", "DF"),
    ]


def _extract_download_url(payload: object) -> str:
    value = payload
    while isinstance(value, list) and value:
        value = value[0]
    if not isinstance(value, str) or not value.startswith("https://"):
        raise RuntimeError(f"Resposta inesperada do proxy do DATASUS: {payload!r}")
    return value


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def download_competencia(competencia: str) -> dict[str, object]:
    """Baixa uma AIH Reduzida pelo portal oficial e registra a camada Bronze."""
    if len(competencia) != 6 or not competencia.isdigit():
        raise ValueError(f"Competência inválida: {competencia!r}. Use AAAAMM.")

    session = requests.Session()
    session.headers.update({"User-Agent": "pipeline-academico-pucminas/1.0"})

    LOGGER.info("Consultando catálogo oficial do DATASUS para %s", competencia)
    catalog = session.post(
        CATALOG_ENDPOINT,
        data=_catalog_payload(competencia),
        timeout=HTTP_TIMEOUT,
    )
    catalog.raise_for_status()
    entries = catalog.json()
    expected_name = f"RDDF{competencia[2:]}.dbc"
    selected = next((item for item in entries if item.get("arquivo") == expected_name), None)
    if selected is None:
        raise FileNotFoundError(
            f"O DATASUS não retornou {expected_name} para a competência {competencia}."
        )

    source_url = selected["endereco"]
    LOGGER.info("Solicitando proxy oficial para %s", source_url)
    proxy = session.post(
        DOWNLOAD_ENDPOINT,
        data={
            "dados[0][arquivo]": expected_name,
            "dados[0][link]": source_url,
        },
        timeout=HTTP_TIMEOUT,
    )
    proxy.raise_for_status()
    zip_url = _extract_download_url(proxy.json())

    TEMP_DIR.mkdir(parents=True, exist_ok=True)
    BRONZE_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=TEMP_DIR) as temp_dir:
        temp_path = Path(temp_dir)
        zip_path = temp_path / "arquivo.zip"
        with session.get(zip_url, stream=True, timeout=HTTP_TIMEOUT) as response:
            response.raise_for_status()
            with zip_path.open("wb") as stream:
                for chunk in response.iter_content(1024 * 1024):
                    if chunk:
                        stream.write(chunk)

        with zipfile.ZipFile(zip_path) as archive:
            names = {Path(name).name: name for name in archive.namelist()}
            if expected_name not in names:
                raise RuntimeError(
                    f"ZIP oficial não contém {expected_name}: {sorted(names)}"
                )
            extracted = temp_path / expected_name
            with archive.open(names[expected_name]) as source, extracted.open("wb") as target:
                while chunk := source.read(1024 * 1024):
                    target.write(chunk)

        checksum = _sha256(extracted)
        competence_dir = BRONZE_DIR / competencia
        competence_dir.mkdir(parents=True, exist_ok=True)
        final_path = competence_dir / f"{checksum[:12]}_{expected_name}"
        if not final_path.exists():
            os.replace(extracted, final_path)

    size = final_path.stat().st_size
    with connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO bronze.arquivo_fonte
                (competencia, nome_arquivo, url_origem, caminho_local,
                 checksum_sha256, tamanho_bytes, ingerido_em)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (competencia, checksum_sha256) DO UPDATE SET
                caminho_local = EXCLUDED.caminho_local,
                tamanho_bytes = EXCLUDED.tamanho_bytes
            RETURNING id, (xmax = 0) AS inserido
            """,
            (
                competencia,
                expected_name,
                source_url,
                str(final_path),
                checksum,
                size,
                datetime.now(timezone.utc),
            ),
        )
        source_id, inserted = cur.fetchone()
        conn.commit()

    LOGGER.info(
        "Bronze %s: %s bytes, sha256=%s, versão_nova=%s",
        competencia,
        size,
        checksum,
        inserted,
    )
    return {
        "source_id": source_id,
        "competencia": competencia,
        "nome_arquivo": expected_name,
        "url_origem": source_url,
        "caminho_local": str(final_path),
        "checksum": checksum,
        "tamanho_bytes": size,
        "versao_nova": bool(inserted),
    }

