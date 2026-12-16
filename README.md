# Pipeline de Indicadores Hospitalares do SIH/SUS

Trabalho final individual da disciplina **Orquestração de Workflows**, do curso de Engenharia de Inteligência Artificial e MLOps da PUC Minas.

- Aluno: Túllio Maciel da Silva
- Professor: Reinaldo Carlos Mendes
- Orquestrador: Apache Airflow
- Situação: pipeline implementado e testado; vídeo de apresentação pendente

## Problema e objetivo

Dados públicos de produção hospitalar são publicados mensalmente, mas precisam ser baixados, tipados, validados e consolidados antes do uso analítico. Este projeto automatiza esse fluxo para as AIHs processadas no Distrito Federal e publica indicadores em PostgreSQL, prontos para consulta por ferramentas de BI.

O projeto conta **AIHs**, não pacientes únicos. Uma AIH é uma autorização/registro de internação processado pelo SIH/SUS; não há deduplicação por pessoa nem tentativa de identificar pacientes.

## Fonte e período

A fonte é exclusivamente pública e oficial:

- [Portal de Transferência de Arquivos do DATASUS](https://datasus.saude.gov.br/transferencia-de-arquivos/)
- Sistema: SIH/SUS
- Arquivo: `RD - AIH Reduzida`
- UF: Distrito Federal (`DF`)
- URL de origem registrada: `ftp://ftp.datasus.gov.br/dissemin/publicos/SIHSUS/200801_/Dados/`
- Período principal testado: janeiro a dezembro de 2024 (`RDDF2401.dbc` a `RDDF2412.dbc`)
- Incremental testado: janeiro de 2025 (`RDDF2501.dbc`)

O FTP oficial não respondeu diretamente no ambiente de teste. Por isso, a Bronze usa o proxy de download do próprio portal oficial do DATASUS, mantendo no catálogo a URL FTP original e o SHA-256 do DBC obtido. Nenhuma fonte alternativa ou dado fabricado é utilizado.

Campos usados do arquivo RD: `ANO_CMPT`, `MES_CMPT`, `N_AIH`, `MUNIC_MOV`, `CNES`, `DT_INTER`, `DT_SAIDA`, `DIAS_PERM`, `MORTE` e `VAL_TOT`.

## Arquitetura

```mermaid
flowchart LR
    A[Portal oficial DATASUS<br/>AIH Reduzida DBC] --> B[Bronze<br/>DBC original + origem<br/>competência + SHA-256]
    B --> C[Silver<br/>descompressão, tipagem<br/>deduplicação e quality gate]
    C --> D[Gold<br/>indicadores por<br/>competência, município e CNES]
    D --> E[PostgreSQL<br/>view para BI]
    F[Apache Airflow<br/>TaskFlow API] --> B
    F --> C
    F --> D
```

### Bronze

O arquivo DBC original é preservado no volume `pipeline_data`, em uma pasta por competência. A tabela `bronze.arquivo_fonte` registra nome, URL oficial, caminho local, tamanho, data de ingestão, competência e checksum SHA-256. A chave única `(competencia, checksum_sha256)` mantém versões corrigidas sem duplicar uma versão já conhecida.

### Silver

O DBC é descompactado para DBF temporário. Somente os campos necessários são tipados e persistidos em `silver.internacao`. A chave primária `(competencia, n_aih)` impede duplicidade de AIH. O reprocessamento substitui a partição da competência dentro de uma transação; se o quality gate falhar, ocorre rollback e a versão anterior permanece.

Validações: partição não vazia, AIH/CNES/município preenchidos, competência coerente, permanência entre 0 e 3.650 dias, valor não negativo, datas coerentes e ausência de duplicidades.

### Gold

`gold.indicadores_hospitalares` agrega por competência, município de movimento e estabelecimento (CNES). Antes do commit, contagem de AIHs, óbitos e valores são reconciliados com a Silver. A view `gold.vw_indicadores_powerbi` expõe os dados sem exigir Power BI para a avaliação.

## Indicadores

- **Quantidade de AIHs:** `COUNT(*)` dos registros reduzidos aceitos na Silver. Não representa pacientes únicos.
- **Média de permanência:** média de `DIAS_PERM` por grupo.
- **Mortalidade hospitalar:** `100 × AIHs com MORTE = 1 / quantidade de AIHs`.
- **Valor total registrado:** soma de `VAL_TOT`.
- **Valor médio por AIH:** média de `VAL_TOT`.

Os valores são registros do SIH/SUS e não devem ser interpretados automaticamente como custo contábil total do hospital.

## Ferramentas e decisões

- **Airflow 2.10.5:** TaskFlow API, agendamento, retries, mapeamento por competência, logs e observabilidade. Foi escolhido por explicitar dependências e estados na interface.
- **Python 3.12:** download, checksum, descompressão DBC e transformação.
- **PostgreSQL 16.6:** transações, restrições, atualização de partições e acesso SQL para BI.
- **Docker Compose:** ambiente reproduzível e isolado, com versões fixadas e volumes persistentes.

O XCom transporta apenas manifestos pequenos e métricas. Os dados hospitalares passam por arquivos e PostgreSQL.

## Como executar do zero

Pré-requisito: Docker Desktop ativo. As portas padrão são `18080` (Airflow) e `15432` (PostgreSQL), configuráveis no `.env`.

No PowerShell, na raiz do repositório:

```powershell
Copy-Item .env.example .env
docker compose --env-file .env build
docker compose --env-file .env up -d postgres
docker compose --env-file .env run --rm airflow-init
docker compose --env-file .env up -d airflow-webserver airflow-scheduler
docker compose --env-file .env ps -a
```

Abra [http://localhost:18080](http://localhost:18080) e entre com `admin` / `admin`. Essas credenciais são apenas locais e podem ser alteradas no `.env`; o arquivo `.env` não é versionado.

Confirme a DAG:

```powershell
docker compose --env-file .env exec -T airflow-scheduler airflow dags list
docker compose --env-file .env exec -T airflow-scheduler airflow dags list-import-errors
```

Para a carga inicial de 2024, ative a DAG na interface e dispare com:

```powershell
$conf='{"competencias":["202401","202402","202403","202404","202405","202406","202407","202408","202409","202410","202411","202412"],"forcar_reprocessamento":false,"simular_falha_fonte":false}'
docker compose --env-file .env exec -T airflow-scheduler airflow dags trigger indicadores_hospitalares_sih_sus --run-id bootstrap_2024 --conf $conf
```

Para uma competência nova, altere a lista, por exemplo para `["202501"]`. Para reprocessar uma correção oficial mesmo que o checksum atual já esteja carregado, use `"forcar_reprocessamento":true`.

Para parar sem apagar dados:

```powershell
docker compose --env-file .env down
```

Não use `down -v` se quiser preservar os volumes.

## Agendamento, idempotência e resiliência

A DAG usa `0 8 10 * *`, no timezone `America/Sao_Paulo`: todo dia 10, às 08:00. Em execução agendada, tenta a competência de três meses antes para acomodar a defasagem da publicação oficial. Competências específicas podem ser informadas em execuções manuais.

- Download: três retries, intervalo de 20 segundos e timeout de 10 minutos.
- Demais tarefas: dois retries, intervalo de 30 segundos.
- `max_active_runs=1` evita duas publicações simultâneas da mesma DAG.
- Apenas duas competências baixam/transformam em paralelo, respeitando a fonte pública e os recursos locais.
- Mesmo checksum: Bronze faz upsert; Silver reconhece a partição atual; Gold substitui a partição em transação.
- Checksum novo para a mesma competência: uma nova versão Bronze é registrada e Silver/Gold são recalculadas.
- Falha de qualidade: nenhuma publicação Gold é confirmada.

## Consultar os resultados

Sem Power BI:

```powershell
docker compose --env-file .env exec -T postgres psql -U airflow -d airflow -c "SELECT * FROM gold.vw_indicadores_powerbi ORDER BY competencia, cnes LIMIT 20;"
```

Para conectar uma ferramenta de BI: servidor `localhost`, porta `15432`, banco/usuário/senha definidos no `.env` e view `gold.vw_indicadores_powerbi`.

## Testes executados em 16/12/2026

1. **Inicialização Compose:** aprovada; PostgreSQL, webserver e scheduler subiram com health checks.
2. **Reconhecimento da DAG:** aprovada; `indicadores_hospitalares_sih_sus`, sem erros de importação.
3. **Ingestão pública real:** aprovada para 202401–202412 e 202501.
4. **Bronze/Silver/Gold:** aprovada; `bootstrap_2024` terminou em `success`.
5. **Validação independente:** aprovada; diferenças entre Silver e Gold iguais a zero para AIHs, óbitos e valores em todas as competências.
6. **Idempotência:** aprovada em 202401; antes/depois: 1 versão Bronze, 19.948 linhas Silver, 32 grupos Gold e 0 duplicidades.
7. **Nova competência:** aprovada em 202501; 20.984 AIHs e R$ 33.585.087,89 reconciliados.
8. **Falha controlada da fonte:** aprovada; quatro tentativas totais (inicial + três retries), DAG final `failed` e tarefas posteriores bloqueadas.
9. **Dados inválidos:** aprovada por teste automatizado; valor negativo gerou `DataQualityError` e nenhuma Gold foi publicada.
10. **Recuperação:** aprovada; `recuperacao_pos_falha` terminou em `success`, sem duplicidades.
11. **Persistência:** aprovada após `docker compose down` e recriação dos containers; 13 competências e 268.974 AIHs permaneceram.
12. **Clonagem limpa:** verificada com repositório local clonado, novos volumes e execução real de uma competência.

Testes automatizados:

```powershell
docker compose --env-file .env exec -T airflow-scheduler pytest -q /opt/airflow/tests
```

Resultado observado: `4 passed`.

Resumo dos indicadores mensais de 2024:

| Competência | AIHs | Média de permanência | Mortalidade | Valor total |
|---|---:|---:|---:|---:|
| 202401 | 19.948 | 5,86 | 3,2735% | R$ 31.875.199,97 |
| 202402 | 20.507 | 5,44 | 2,8332% | R$ 29.496.708,95 |
| 202403 | 21.881 | 5,29 | 2,7878% | R$ 32.481.900,39 |
| 202404 | 22.385 | 5,78 | 2,9082% | R$ 33.999.060,01 |
| 202405 | 21.696 | 5,60 | 3,0098% | R$ 34.269.153,14 |
| 202406 | 20.792 | 5,54 | 2,7030% | R$ 32.100.086,95 |
| 202407 | 21.549 | 5,51 | 2,8540% | R$ 34.671.981,21 |
| 202408 | 21.205 | 5,68 | 2,9663% | R$ 36.371.010,16 |
| 202409 | 19.435 | 5,60 | 2,9534% | R$ 31.429.804,60 |
| 202410 | 20.323 | 5,79 | 2,8096% | R$ 31.355.363,07 |
| 202411 | 19.729 | 5,73 | 2,7979% | R$ 31.476.040,49 |
| 202412 | 18.540 | 6,16 | 2,8317% | R$ 31.352.970,48 |

## Limitações

- O arquivo RD representa AIHs processadas, não pacientes únicos nem toda internação ocorrida fora do escopo do SIH/SUS.
- Competências recentes podem sofrer revisão ou ainda não estar publicadas; o checksum permite detectar correções.
- Nomes de município e estabelecimento não são enriquecidos; são mantidos os códigos oficiais `MUNIC_MOV` e `CNES`.
- O proxy oficial do portal é uma dependência externa e pode ficar indisponível.
- As credenciais padrão servem apenas ao ambiente acadêmico local.

## Vídeo de apresentação

**Pendente.** Após a gravação de 5 a 10 minutos, adicionar aqui o link (YouTube não listado ou Google Drive) e as instruções de acesso. A entrega não está completa enquanto este item não for preenchido.

