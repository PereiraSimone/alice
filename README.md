# Framework A.L.I.C.E. — *Adaptive Logic for Ingestion and Continuous Evaluation*

Implementação de referência e suíte experimental de **Data Quality & DataOps** da monografia de especialização **USP/PECE (2026)**:

> **Título:** *Garantia de Qualidade e DataOps: Proposta de um Framework Adaptativo para Pipelines de Dados*  
> **Autora:** Simone Pereira Pinto  
> **Domínio do Estudo de Caso:** Base Pública de Estabelecimentos do CNPJ (Receita Federal do Brasil — RFB), incluindo compatibilidade com o **CNPJ Alfanumérico (IN RFB nº 2.229/2024)**.

---

## Arquitetura e Estrutura do Repositório

```text
eedb-018_monografia-alice/
├── Dockerfile                                    # Imagem apache/spark:3.4.0-python3 + Soda Core 3.3.2 + scikit-learn + pytest
├── docker-compose.yaml                           # Serviços alice-data-quality-framework (execução) e alice-tests (24 cenários)
├── requirements.txt                              # Dependências Python alinhadas ao ambiente Spark/Soda
├── soda_checks/
│   └── cnpj_estabelecimentos_checks.yaml         # Contrato declarativo SodaCL (12 checks: volume, completude, unicidade, regex, domínio, schema)
├── src/
│   ├── app_analyses.py                           # Orquestrador CLI com formatador de auditoria do Quadro 6 e saída JSON/HTML
│   ├── governance/
│   │   ├── framework_accuracy_validator.py       # Integração Soda Core (SparkDF) + RandomForest para calibração de thresholds
│   │   ├── ml_service.py                         # Cálculo de PSI (drift) e K-Means (PySpark MLlib)
│   │   └── quality_predictor_strategy.py         # Padrão Strategy: CnpjQualityPredictor (IsolationForest) e QualityPredictorContext
│   └── resources/
│       ├── datasets/cnpj_estabelecimentos.json   # Metadados oficiais dos 30 campos do layout RFB
│       ├── feature_engineering/                  # Definição de métricas derivadas para monitoramento preditivo
│       └── schemas/                              # Schema estrutural PySpark para validação
└── tests/
    ├── conftest.py                               # Hook pytest que gera relatorio_evidencias_banca.html e .json automaticamente
    ├── test_alice_cnpj_quality.py                # 2 testes E2E (Happy Path e Circuit-Breaker + IsolationForest)
    └── test_medallion_cnpj_fake_scenarios.py     # 22 cenários (11 positivos + 11 negativos) cobrindo toda a monografia
```

---

## Matriz de Rastreabilidade (`Monografia ↔ Código ↔ Teste`)

| Seção / Quadro da Monografia | Conceito / Requisito Comprovado | Implementação no Repositório | Testes Automatizados (`pytest`) |
| :--- | :--- | :--- | :--- |
| **Seção 2.3** (pp. 24–26) | 7 Dimensões de Qualidade (*Completude, Unicidade, Validade, Consistência, Razoabilidade, Acurácia, Pontualidade*) | `soda_checks/cnpj_estabelecimentos_checks.yaml` | `test_06a/b`, `test_07a/b`, `test_08a/b` |
| **Seção 2.4** (pp. 27–29) | Pirâmide de Testes aplicada a DataOps (Base, Intermediário, Topo) | `tests/conftest.py` (classificação automática), `tests/` | Todos os 24 testes (`test_01a`..`test_11b`, `test_sucesso`/`test_insucesso`) |
| **Seção 2.5** (pp. 29–32) | *Configuration-as-Code* (CaC): reprodutibilidade determinística entre ambientes (`dev`/`homolog`) | `soda_checks/cnpj_estabelecimentos_checks.yaml`, `FrameworkAccuracyValidator` | `test_02a` (positivo), `test_02b` (negativo) |
| **Seção 3.2.1** (pp. 37–38) | Frente 1 (CI/CD Quality Gate): validação sintática e estrutural de contratos YAML/JSON antes do deploy | `soda_checks/cnpj_estabelecimentos_checks.yaml`, `src/resources/` | `test_01a` (positivo), `test_01b` (negativo) |
| **Seção 3.2.2** (pp. 38–40) | Frente 2 (Runtime & Observabilidade): coleta de métricas do Soda Core, RandomForest e `IsolationForest` | `FrameworkAccuracyValidator`, `CnpjQualityPredictor`, `QualityPredictorContext` | `test_10a/b`, `test_11a/b`, `test_sucesso_contrato`, `test_insucesso_contrato` |
| **Seção 3.3** (pp. 40–41) | PoC sobre dados públicos RFB e transição para **CNPJ Alfanumérico (IN RFB nº 2.229/2024)** | Regex `^[A-Z0-9]{8}$` / `^[0-9]{2}$` em `cnpj_estabelecimentos_checks.yaml` | `test_03a/b` (baseline numérico), `test_04a/b` (transição alfanumérica & bug `cast('bigint')`) |
| **Seção 3.4.2 — Quadro 4** (p. 46) | Produtos Gold (*CNPJ Estabelecimentos 360*, *Rede Societária QSA com hash SHA-256 LGPD*, *Score PJ*) | Contratos SodaCL inline de camada Gold e validação de máscara LGPD | `test_09a` (positivo), `test_09b` (negativo — CPF exposto / score inválido) |
| **Seção 3.4.3 — Quadro 5** (pp. 47–48) | Regras declarativas SodaCL (`row_count > 0`, `missing_count = 0`, `duplicate_count = 0`, `valid regex`, `schema`) | `soda_checks/cnpj_estabelecimentos_checks.yaml` | `test_03a`..`test_07b` |
| **Seção 4.0** (pp. 49–50) | Experimento de regressão (*Schema Enforcement*): rejeição de coluna `cnpj_basico` tipada como `BIGINT` | Bloco `schema:` em `cnpj_estabelecimentos_checks.yaml` | `test_05a` (STRING aprovado), `test_05b` (BIGINT bloqueado) |
| **Seção 4.1** (pp. 50–51) | Reprodução do **PR #3** bloqueado no CI/CD por 1 único registro nulo em `cnpj_basico` | `missing_count(cnpj_basico) = 0` + `FrameworkAccuracyValidator` | `test_06a` (sem nulos), `test_06b` (1 nulo aciona Circuit-Breaker) |
| **Seção 4.2 — Quadro 6** (pp. 52–54) | Log de auditoria estruturado, decisão `PASS` / `BLOCK (Exit Code 1)` e monitoramento preditivo legível | `format_quadro6_report()`, `print_quadro6_console()`, `save_quadro6_artifacts()` em `src/app_analyses.py` | Execução via `alice-data-quality-framework` e validação E2E |

---

## Execução via Docker

### 1. Executar a suíte completa de 24 testes e gerar o Relatório da Banca
```bash
docker compose run --rm alice-tests
```
* **Saída no terminal:** Execução dos 24 cenários (`100% PASSED`) agrupados entre testes unitários, contratos em runtime, regressão e ML.
* **Artefatos gerados automaticamente em `./data_output/`:**
  * `./data_output/relatorio_evidencias_banca.html` — Relatório visual pronto para apresentação à banca, agrupado por camada da Pirâmide de Testes (Seção 2.4) e seção da monografia.
  * `./data_output/relatorio_evidencias_banca.json` — Evidências estruturadas em JSON.

### 2. Executar o job de auditoria e gerar o Quadro 6
```bash
docker compose up --build alice-data-quality-framework
```
* **Saída no terminal:** Tabela formatada no padrão do **Quadro 6** (Seção 4.2), decisão do Circuit-Breaker (`PASS` / `BLOCK`) e classificação legível do `IsolationForest` (`NORMAL` / `ANOMALIA DETECTADA`).
* **Artefatos gerados em `./data_output/execution_result/`:**
  * `./data_output/execution_result/quadro6_auditoria_alice.html`
  * `./data_output/execution_result/quadro6_auditoria_alice.json`
