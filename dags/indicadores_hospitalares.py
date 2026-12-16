from __future__ import annotations

from datetime import timedelta

import pendulum
import requests
from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

from pipeline.datasus import download_competencia
from pipeline.db import initialize_database
from pipeline.gold import publish_competencia
from pipeline.quality import validate_gold
from pipeline.db import connection
from pipeline.silver import process_manifest

TIMEZONE = pendulum.timezone("America/Sao_Paulo")


@dag(
    dag_id="indicadores_hospitalares_sih_sus",
    description="Arquitetura Medalhão para AIH Reduzida pública do SIH/SUS - Distrito Federal",
    schedule="0 8 10 * *",
    start_date=pendulum.datetime(2024, 1, 1, tz=TIMEZONE),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "tullio-maciel",
        "retries": 2,
        "retry_delay": timedelta(seconds=30),
    },
    params={
        "competencias": Param(
            [],
            type="array",
            items={"type": "string", "pattern": "^[0-9]{6}$"},
            description="Lista AAAAMM. Vazia processa o mês anterior ao intervalo da DAG.",
        ),
        "forcar_reprocessamento": Param(False, type="boolean"),
        "simular_falha_fonte": Param(
            False,
            type="boolean",
            description="Uso exclusivo do teste acadêmico de retries.",
        ),
    },
    tags=["datasus", "sih", "medalhao", "hospitalar"],
)
def indicadores_hospitalares():
    @task(task_id="inicializar_banco")
    def inicializar_banco() -> None:
        initialize_database()

    @task(task_id="resolver_competencias")
    def resolver_competencias() -> list[str]:
        context = get_current_context()
        configured = context["params"].get("competencias") or []
        if configured:
            competencies = sorted(set(str(item) for item in configured))
        else:
            # A defasagem de três meses reduz falhas por competência ainda não publicada.
            reference = context["data_interval_end"].in_timezone(TIMEZONE).subtract(months=3)
            competencies = [reference.format("YYYYMM")]
        for value in competencies:
            if len(value) != 6 or not value.isdigit() or not 1 <= int(value[4:]) <= 12:
                raise ValueError(f"Competência inválida: {value!r}")
        return competencies

    @task(
        task_id="bronze_download",
        retries=3,
        retry_delay=timedelta(seconds=20),
        execution_timeout=timedelta(minutes=10),
        max_active_tis_per_dag=2,
    )
    def bronze_download(competencia: str) -> dict[str, object]:
        context = get_current_context()
        if context["params"].get("simular_falha_fonte"):
            raise requests.ConnectionError("Falha controlada da fonte para validar retries.")
        return download_competencia(competencia)

    @task(
        task_id="silver_padronizar",
        execution_timeout=timedelta(minutes=15),
        max_active_tis_per_dag=2,
    )
    def silver_padronizar(manifest: dict[str, object]) -> dict[str, object]:
        context = get_current_context()
        return process_manifest(
            manifest,
            force=bool(context["params"].get("forcar_reprocessamento")),
        )

    @task(task_id="gold_publicar", execution_timeout=timedelta(minutes=5))
    def gold_publicar(silver_result: dict[str, object]) -> dict[str, object]:
        return publish_competencia(str(silver_result["competencia"]))

    @task(task_id="validar_publicacao")
    def validar_publicacao(gold_result: dict[str, object]) -> dict[str, object]:
        competencia = str(gold_result["competencia"])
        with connection() as conn, conn.cursor() as cur:
            return validate_gold(cur, competencia)

    init = inicializar_banco()
    competencies = resolver_competencias()
    init >> competencies
    manifests = bronze_download.expand(competencia=competencies)
    silver_results = silver_padronizar.expand(manifest=manifests)
    gold_results = gold_publicar.expand(silver_result=silver_results)
    validar_publicacao.expand(gold_result=gold_results)


indicadores_hospitalares()

