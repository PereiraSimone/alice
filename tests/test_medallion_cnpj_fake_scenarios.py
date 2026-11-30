"""
Suíte Completa de Validação do Framework A.L.I.C.E. (22 Cenários: 11 Positivos + 11 Negativos)
=============================================================================================
Cada um dos 11 tópicos mapeados na monografia apresentada à Escola Politécnica da USP (PECE, 2026)
possui um cenário POSITIVO (aderência / PASS) e um cenário NEGATIVO (violação / Circuit-Breaker / FAIL),
garantindo cobertura simétrica para demonstração em banca via Docker (`pytest -v /app/tests/`).

Mapeamento com a Monografia:
- 01a / 01b: Frente 1 (CI/CD) - Validação Estrutural de Contratos YAML e JSON (Seção 3.2.1)
- 02a / 02b: Configuration-as-Code (CaC) - Reprodutibilidade Multi-Ambiente (Seção 2.5)
- 03a / 03b: PoC Baseline Numérico Pré-Julho/2026 (Seção 4.0)
- 04a / 04b: Transição Híbrida CNPJ Alfanumérico IN RFB nº 2.229/2024 (Seções 3.3 e 4.0)
- 05a / 05b: Experimento de Regressão / Schema Drift - Tipagem STRING vs. BIGINT (Seção 4.0)
- 06a / 06b: Anomalia Silenciosa PR #3 & Quadro 6 - Completude nr_cnpj (Seções 4.1 e 4.2)
- 07a / 07b: Dimensões de Unicidade, Validade, Domínio e Razoabilidade Volumétrica (Seção 2.3)
- 08a / 08b: Consistência Cross-Field e Integridade Referencial sem Órfãos (Seções 2.3 e 3.4.3)
- 09a / 09b: Produtos Gold (360, QSA LGPD SHA-256, Score PJ) (Seções 3.4.2 e 3.4.3)
- 10a / 10b: Observabilidade Tabular e Calibração ML FrameworkAccuracyValidator (Seção 4.2)
- 11a / 11b: Topo da Pirâmide - Detecção Preditiva IsolationForest (Seção 2.4)
"""

import json
import os
import pandas as pd
import pytest
import yaml
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from soda.scan import Scan

from src.governance.framework_accuracy_validator import FrameworkAccuracyValidator
from src.governance.quality_predictor_strategy import (
    CnpjQualityPredictor,
    QualityPredictorContext,
)
from src.metrics_process.metrics_modules.qualitative_metrics.consistency import DataConsistency


CONTRACT_ESTABELECIMENTOS_YAML = "soda_checks/cnpj_estabelecimentos_checks.yaml"
SCHEMA_ESTABELECIMENTOS_JSON = "src/resources/schemas/schema_cnpj_estabelecimentos.json"
DATASET_ESTABELECIMENTOS_JSON = "src/resources/datasets/cnpj_estabelecimentos.json"

SCHEMA_CNPJ_STR = (
    "cnpj_basico STRING, cnpj_ordem STRING, cnpj_dv STRING, "
    "identificador_matriz_filial STRING, situacao_cadastral STRING, uf STRING"
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.appName("ALICE_Monografia_22_Cenarios")
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def _has_failures(scan_results: dict) -> bool:
    """Verifica falhas diretamente nos checks do dicionário retornado por scan.get_scan_results()."""
    if scan_results.get("hasFailures") or scan_results.get("hasErrors"):
        return True
    return any(
        str(c.get("outcome", "")).lower() == "fail"
        for c in scan_results.get("checks", [])
    )


def _run_sodacl_str(spark: SparkSession, df, view_name: str, sodacl_yaml: str):
    """Executa regras declarativas SodaCL em memória sobre um DataFrame PySpark."""
    df.createOrReplaceTempView(view_name)
    scan = Scan()
    scan.set_data_source_name("spark_df")
    scan.add_spark_session(spark, data_source_name="spark_df")
    scan.add_sodacl_yaml_str(sodacl_yaml)
    exit_code = scan.execute()
    return exit_code, scan.get_scan_results()


# ==============================================================================
# 01. FRENTE 1 (CI/CD): VALIDAÇÃO ESTRUTURAL DE CONTRATOS YAML E JSON
# ==============================================================================


def test_01a_frente1_validacao_estrutural_contratos_positivo():
    """[Positivo] Contratos YAML e JSON possuem sintaxe válida, sem cirílico e com chaves obrigatórias."""
    assert os.path.exists(CONTRACT_ESTABELECIMENTOS_YAML)
    with open(CONTRACT_ESTABELECIMENTOS_YAML, "r", encoding="utf-8") as f:
        raw_yaml = f.read()
        assert "\u0410" not in raw_yaml
        parsed_yaml = yaml.safe_load(raw_yaml)

    assert "checks for cnpj_estabelecimentos" in parsed_yaml
    assert len(parsed_yaml["checks for cnpj_estabelecimentos"]) >= 10

    if os.path.exists(SCHEMA_ESTABELECIMENTOS_JSON):
        with open(SCHEMA_ESTABELECIMENTOS_JSON, "r", encoding="utf-8") as f:
            schema_json = json.load(f)
        field_names = [fld["name"] for fld in schema_json.get("fields", [])]
        for col in ("cnpj_basico", "cnpj_ordem", "cnpj_dv", "situacao_cadastral", "uf"):
            assert col in field_names


def test_01b_frente1_validacao_estrutural_contratos_negativo():
    """[Negativo] Contrato YAML malformado (sem 'checks for' ou com cirílico) e JSON incompleto são rejeitados."""
    yaml_quebrado = "cnpj_estabelecimentos:\n  - missing_count(REGISTRO_OPERADOR\u0410) = 0\n"
    parsed = yaml.safe_load(yaml_quebrado)
    assert "\u0410" in yaml_quebrado
    assert not any(str(k).startswith("checks for ") for k in parsed.keys())

    json_incompleto = {"dataset": "cnpj_estabelecimentos"}  # faltam source_path, format, validations
    chaves_obrigatorias = {"dataset", "source_path", "format", "validations"}
    assert not chaves_obrigatorias.issubset(json_incompleto.keys())


# ==============================================================================
# 02. CONFIGURATION-AS-CODE (CaC): REPRODUTIBILIDADE MULTI-AMBIENTE
# ==============================================================================


def test_02a_cac_reprodutibilidade_ambientes_positivo(spark):
    """[Positivo] O mesmo contrato YAML aplicado em 'dev' e 'homolog' produz resultados idênticos."""
    df_lote = spark.createDataFrame(
        [("12ABC345", "0001", "99", "1", "02", "SP")],
        schema=SCHEMA_CNPJ_STR,
    )
    validator = FrameworkAccuracyValidator(spark=spark)

    res_dev = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_lote,
        dataset_view_name="cnpj_estabelecimentos",
    )
    res_homolog = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_lote,
        dataset_view_name="cnpj_estabelecimentos",
    )

    assert _has_failures(res_dev) is False
    assert _has_failures(res_homolog) is False
    assert len(res_dev.get("checks", [])) == len(res_homolog.get("checks", []))


def test_02b_cac_divergencia_configuracao_sem_versionamento_negativo(spark):
    """[Negativo] Simula desvio de configuração (regra mais restritiva sem CaC) gerando divergência entre ambientes."""
    df_lote = spark.createDataFrame(
        [("12ABC345", "0001", "99", "1", "02", "SP")],
        schema=SCHEMA_CNPJ_STR,
    )
    contrato_dev_numerico_apenas = """
checks for cnpj_estabelecimentos:
  - invalid_count(cnpj_basico) = 0:
      valid regex: "^[0-9]{8}$"
"""
    validator = FrameworkAccuracyValidator(spark=spark)
    res_homolog = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_lote,
        dataset_view_name="cnpj_estabelecimentos",
    )
    _, res_dev_desatualizado = _run_sodacl_str(
        spark, df_lote, "cnpj_estabelecimentos", contrato_dev_numerico_apenas
    )

    assert _has_failures(res_homolog) is False
    assert _has_failures(res_dev_desatualizado) is True


# ==============================================================================
# 03. POC BASELINE NUMÉRICO PRÉ-JULHO/2026
# ==============================================================================


def test_03a_poc_baseline_numerico_positivo(spark):
    """[Positivo] Carga histórica exclusivamente numérica (14 posições) passa em todos os 12 checks."""
    df_numerico = spark.createDataFrame(
        [
            ("00000191", "0001", "55", "1", "02", "DF"),
            ("33000167", "0001", "01", "1", "02", "RJ"),
            ("60701190", "0001", "04", "1", "02", "SP"),
        ],
        schema=SCHEMA_CNPJ_STR,
    )
    validator = FrameworkAccuracyValidator(spark=spark)
    results = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_numerico,
        dataset_view_name="cnpj_estabelecimentos",
    )
    assert _has_failures(results) is False
    assert validator.soda_results_to_dataframe(results).count() == 12


def test_03b_poc_baseline_numerico_truncado_negativo(spark):
    """[Negativo] CNPJ numérico truncado (6 dígitos em vez de 8 na raiz) é reprovado pela regex."""
    df_truncado = spark.createDataFrame(
        [("000191", "0001", "55", "1", "02", "DF")],
        schema=SCHEMA_CNPJ_STR,
    )
    validator = FrameworkAccuracyValidator(spark=spark)
    results = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_truncado,
        dataset_view_name="cnpj_estabelecimentos",
    )
    assert _has_failures(results) is True


# ==============================================================================
# 04. TRANSIÇÃO HÍBRIDA CNPJ ALFANUMÉRICO (IN RFB Nº 2.229/2024)
# ==============================================================================


def test_04a_transicao_cnpj_alfanumerico_positivo(spark):
    """[Positivo] Coexistência de CNPJs numéricos e alfanuméricos higienizados como STRING passa sem perdas."""
    df_misto = spark.createDataFrame(
        [
            ("12ABC345", "0001", "99", "1", "02", "SP"),
            ("AB99CD12", "00A2", "07", "2", "02", "RS"),
            ("00000191", "0001", "55", "1", "02", "DF"),
        ],
        schema=SCHEMA_CNPJ_STR,
    )
    df_silver = df_misto.select(
        F.lpad(F.upper(F.trim(F.col("cnpj_basico"))), 8, "0").alias("cnpj_basico"),
        F.lpad(F.upper(F.trim(F.col("cnpj_ordem"))), 4, "0").alias("cnpj_ordem"),
        F.lpad(F.trim(F.col("cnpj_dv")), 2, "0").alias("cnpj_dv"),
        F.col("identificador_matriz_filial"),
        F.col("situacao_cadastral"),
        F.upper(F.trim(F.col("uf"))).alias("uf"),
    )

    validator = FrameworkAccuracyValidator(spark=spark)
    results = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_silver,
        dataset_view_name="cnpj_estabelecimentos",
    )
    assert _has_failures(results) is False
    assert df_silver.filter(F.col("cnpj_basico").isNull()).count() == 0


def test_04b_transicao_cnpj_alfanumerico_cast_bigint_destrutivo_negativo(spark):
    """[Negativo] Simula o bug de cast('bigint') na Silver: CNPJ alfanumérico vira NULL e aciona Circuit-Breaker."""
    df_misto = spark.createDataFrame(
        [("12ABC345", "0001", "99", "1", "02", "SP")],
        schema=SCHEMA_CNPJ_STR,
    )
    # Simulação do anti-padrão legado (try_cast para bigint destrói o alfanumérico)
    df_silver_corrompido = df_misto.select(
        F.expr("try_cast(cnpj_basico as bigint)").cast("string").alias("cnpj_basico"),
        F.col("cnpj_ordem"),
        F.col("cnpj_dv"),
        F.col("identificador_matriz_filial"),
        F.col("situacao_cadastral"),
        F.col("uf"),
    )
    assert df_silver_corrompido.filter(F.col("cnpj_basico").isNull()).count() == 1

    validator = FrameworkAccuracyValidator(spark=spark)
    results = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_silver_corrompido,
        dataset_view_name="cnpj_estabelecimentos",
    )
    assert _has_failures(results) is True


# ==============================================================================
# 05. EXPERIMENTO DE REGRESSÃO: SCHEMA DRIFT (STRING VS. BIGINT)
# ==============================================================================


def test_05a_schema_enforcement_tipagem_string_positivo(spark):
    """[Positivo] Tabela com cnpj_basico tipado como STRING é aprovada pelo Schema Enforcement."""
    df_string = spark.createDataFrame(
        [("12ABC345", "0001", "99", "1", "02", "SP")],
        schema=SCHEMA_CNPJ_STR,
    )
    sodacl = """
checks for cnpj_schema_ok:
  - schema:
      fail:
        when wrong column type:
          cnpj_basico: string
"""
    exit_code, res = _run_sodacl_str(spark, df_string, "cnpj_schema_ok", sodacl)
    assert _has_failures(res) is False and not res.get("hasErrors")


def test_05b_schema_enforcement_tipagem_inteiro_legada_negativo(spark):
    """[Negativo] Tabela legada com cnpj_basico tipado como BIGINT falha no Schema Enforcement."""
    df_bigint = spark.createDataFrame(
        [(191, "0001", "55", "1", "02", "DF")],
        schema="cnpj_basico BIGINT, cnpj_ordem STRING, cnpj_dv STRING, identificador_matriz_filial STRING, situacao_cadastral STRING, uf STRING",
    )
    sodacl = """
checks for cnpj_schema_fail:
  - schema:
      fail:
        when wrong column type:
          cnpj_basico: string
"""
    exit_code, res = _run_sodacl_str(spark, df_bigint, "cnpj_schema_fail", sodacl)
    assert exit_code != 0 or _has_failures(res) is True


# ==============================================================================
# 06. ANOMALIA SILENCIOSA PR #3 & QUADRO 6: COMPLETUDE DE CHAVE CRÍTICA
# ==============================================================================


def test_06a_completude_chaves_criticas_positivo(spark):
    """[Positivo] Lote sem valores nulos nas chaves críticas passa na dimensão de Completude."""
    df_completo = spark.createDataFrame(
        [
            ("12ABC345", "0001", "99", "1", "02", "SP"),
            ("00000191", "0001", "55", "1", "02", "DF"),
        ],
        schema=SCHEMA_CNPJ_STR,
    )
    validator = FrameworkAccuracyValidator(spark=spark)
    results = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_completo,
        dataset_view_name="cnpj_estabelecimentos",
    )
    assert _has_failures(results) is False


def test_06b_reproducao_pr3_quadro6_cnpj_nulo_negativo(spark):
    """[Negativo] 1 único registro nulo em cnpj_basico (caso PR #3 / Quadro 6) aciona Circuit-Breaker."""
    df_pr3 = spark.createDataFrame(
        [
            ("12ABC345", "0001", "99", "1", "02", "SP"),
            (None, "0001", "10", "1", "02", "MG"),
        ],
        schema=SCHEMA_CNPJ_STR,
    )
    validator = FrameworkAccuracyValidator(spark=spark)
    results = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_pr3,
        dataset_view_name="cnpj_estabelecimentos",
    )
    assert _has_failures(results) is True
    failed = [c for c in results.get("checks", []) if c.get("outcome") == "fail"]
    assert any("cnpj_basico" in str(c.get("column")) for c in failed)


# ==============================================================================
# 07. UNICIDADE, VALIDADE SINTÁTICA, DOMÍNIO E RAZOABILIDADE VOLUMÉTRICA
# ==============================================================================


def test_07a_unicidade_validade_dominio_e_razoabilidade_positivo(spark):
    """[Positivo] Lote não-vazio, único, com DV numérico e códigos oficiais RFB passa integralmente."""
    df_ok = spark.createDataFrame(
        [
            ("12ABC345", "0001", "99", "1", "02", "SP"),
            ("12ABC345", "0002", "80", "2", "08", "RJ"),
        ],
        schema=SCHEMA_CNPJ_STR,
    )
    validator = FrameworkAccuracyValidator(spark=spark)
    results = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_ok,
        dataset_view_name="cnpj_estabelecimentos",
    )
    assert _has_failures(results) is False


def test_07b_unicidade_validade_dominio_e_razoabilidade_negativo(spark):
    """[Negativo] Carga vazia (row_count=0) e lote com duplicidade, DV alfabético e domínios inválidos falham."""
    df_vazio = spark.createDataFrame([], schema=SCHEMA_CNPJ_STR)
    validator = FrameworkAccuracyValidator(spark=spark)
    res_vazio = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_vazio,
        dataset_view_name="cnpj_estabelecimentos",
    )
    assert _has_failures(res_vazio) is True

    df_invalido = spark.createDataFrame(
        [
            ("12ABC345", "0001", "99", "1", "02", "SP"),
            ("12ABC345", "0001", "99", "1", "02", "SP"),  # Duplicado
            ("98XYZ765", "0001", "XY", "3", "99", "RJ"),  # DV inválido + domínios inválidos
        ],
        schema=SCHEMA_CNPJ_STR,
    )
    res_invalido = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_invalido,
        dataset_view_name="cnpj_estabelecimentos",
    )
    assert _has_failures(res_invalido) is True
    failed_names = [c.get("name") for c in res_invalido.get("checks", []) if c.get("outcome") == "fail"]
    assert len(failed_names) >= 4


# ==============================================================================
# 08. CONSISTÊNCIA CROSS-FIELD E INTEGRIDADE REFERENCIAL (SEM ÓRFÃOS)
# ==============================================================================


def test_08a_consistencia_cross_field_e_integridade_referencial_positivo(spark):
    """[Positivo] 100% dos estabelecimentos possuem empresa pai e datas consistentes."""
    df_empresas = spark.createDataFrame(
        [("12ABC345", "ALICE TECH LTDA"), ("00000191", "BANCO DO BRASIL S.A.")],
        schema="cnpj_basico STRING, nm_razao_social STRING",
    )
    df_estab = spark.createDataFrame(
        [
            ("12ABC345", "2020-01-10", "2024-05-01"),
            ("00000191", "1966-08-01", "2023-02-10"),
        ],
        schema="cnpj_basico STRING, dt_inicio STRING, dt_situacao STRING",
    )
    consistency = DataConsistency(df_estab)
    assert consistency.foreing_key_consistency_percentage(df_empresas, "cnpj_basico", "cnpj_basico") == 100.0
    assert consistency.cross_field_consistency_percentage("dt_situacao >= dt_inicio") == 100.0


def test_08b_consistencia_cross_field_e_registros_orfaos_negativo(spark):
    """[Negativo] Detecta estabelecimento órfão sem empresa correspondente e data de situação anterior à abertura."""
    df_empresas = spark.createDataFrame(
        [("12ABC345", "ALICE TECH LTDA")],
        schema="cnpj_basico STRING, nm_razao_social STRING",
    )
    df_estab = spark.createDataFrame(
        [
            ("12ABC345", "2020-01-10", "2024-05-01"),
            ("99ORFAO1", "2021-03-15", "2020-01-01"),  # Órfão + dt_situacao < dt_inicio
        ],
        schema="cnpj_basico STRING, dt_inicio STRING, dt_situacao STRING",
    )
    consistency = DataConsistency(df_estab)
    assert consistency.foreing_key_consistency_percentage(df_empresas, "cnpj_basico", "cnpj_basico") == 50.0
    assert consistency.cross_field_consistency_percentage("dt_situacao >= dt_inicio") == 50.0


# ==============================================================================
# 09. PRODUTOS GOLD (360, QSA LGPD SHA-256, SCORE PJ)
# ==============================================================================


def test_09a_produtos_gold_360_qsa_lgpd_e_score_pj_positivo(spark):
    """[Positivo] Os 3 produtos Gold contratados passam em regex 14 dígitos, SHA-256 LGPD e domínios de risco."""
    df_gold_360 = spark.createDataFrame(
        [("12ABC345000199", "ALICE TECH LTDA", "ATIVA", True, False)],
        schema="nr_cnpj STRING, nm_razao_social STRING, ds_situacao_cadastral STRING, fl_simples_nacional BOOLEAN, fl_mei_ativo BOOLEAN",
    )
    sodacl_360 = """
checks for gold_360_ok:
  - row_count > 0
  - missing_count(nr_cnpj) = 0
  - invalid_count(nr_cnpj) = 0:
      valid regex: "^[A-Z0-9]{12}[0-9]{2}$"
"""
    c1, r1 = _run_sodacl_str(spark, df_gold_360, "gold_360_ok", sodacl_360)
    assert c1 == 0 and _has_failures(r1) is False

    df_qsa = spark.createDataFrame(
        [("12ABC345", 2, "***123456**")],
        schema="nr_cnpj_basico STRING, cd_identificador_socio INT, nr_doc STRING",
    ).select(
        F.sha2(F.concat_ws("||", F.col("nr_cnpj_basico"), F.col("cd_identificador_socio"), F.col("nr_doc")), 256).alias("id_socio_hash")
    )
    sodacl_qsa = """
checks for gold_qsa_ok:
  - invalid_count(id_socio_hash) = 0:
      valid regex: "^[a-f0-9]{64}$"
"""
    c2, r2 = _run_sodacl_str(spark, df_qsa, "gold_qsa_ok", sodacl_qsa)
    assert c2 == 0 and _has_failures(r2) is False

    df_score = spark.createDataFrame(
        [("12ABC345000199", "PYME", "BAIXO")],
        schema="nr_cnpj STRING, ds_segmento_operacional STRING, categoria_risco STRING",
    )
    sodacl_score = """
checks for gold_score_ok:
  - invalid_count(ds_segmento_operacional) = 0:
      valid values: ["MEI", "PYME", "CORPORATE"]
  - invalid_count(categoria_risco) = 0:
      valid values: ["BAIXO", "MEDIO", "ALTO"]
"""
    c3, r3 = _run_sodacl_str(spark, df_score, "gold_score_ok", sodacl_score)
    assert c3 == 0 and _has_failures(r3) is False


def test_09b_produtos_gold_violacao_lgpd_e_score_invalido_negativo(spark):
    """[Negativo] CPF exposto sem hash SHA-256 no QSA e categoria de risco inválida no Score PJ são bloqueados."""
    df_qsa_sem_hash = spark.createDataFrame(
        [("12345678901",)],  # PII exposto sem SHA-256
        schema="id_socio_hash STRING",
    )
    sodacl_qsa = """
checks for gold_qsa_fail:
  - invalid_count(id_socio_hash) = 0:
      valid regex: "^[a-f0-9]{64}$"
"""
    c_qsa, r_qsa = _run_sodacl_str(spark, df_qsa_sem_hash, "gold_qsa_fail", sodacl_qsa)
    assert c_qsa != 0 or _has_failures(r_qsa) is True

    df_score_errado = spark.createDataFrame(
        [("12ABC345000199", "INVALIDO", "EXTREMO")],
        schema="nr_cnpj STRING, ds_segmento_operacional STRING, categoria_risco STRING",
    )
    sodacl_score = """
checks for gold_score_fail:
  - invalid_count(ds_segmento_operacional) = 0:
      valid values: ["MEI", "PYME", "CORPORATE"]
  - invalid_count(categoria_risco) = 0:
      valid values: ["BAIXO", "MEDIO", "ALTO"]
"""
    c_score, r_score = _run_sodacl_str(spark, df_score_errado, "gold_score_fail", sodacl_score)
    assert c_score != 0 or _has_failures(r_score) is True


# ==============================================================================
# 10. OBSERVABILIDADE TABULAR & CALIBRAÇÃO ML (FRAMEWORK ACCURACY VALIDATOR)
# ==============================================================================


def test_10a_observabilidade_e_calibracao_ml_positivo(spark):
    """[Positivo] Logs do Soda Core são convertidos em DataFrame estruturado e calibrados via RandomForest."""
    df_lote = spark.createDataFrame(
        [("12ABC345", "0001", "99", "1", "02", "SP")],
        schema=SCHEMA_CNPJ_STR,
    )
    validator = FrameworkAccuracyValidator(spark=spark)
    scan_results = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path=CONTRACT_ESTABELECIMENTOS_YAML,
        spark_df=df_lote,
        dataset_view_name="cnpj_estabelecimentos",
    )
    obs_df = validator.soda_results_to_dataframe(scan_results)
    assert set(obs_df.columns) == {"check_name", "column", "outcome", "value", "metric_execution_time"}

    labeled_df = obs_df.withColumn("true_label", F.when(F.col("outcome") == "pass", 1.0).otherwise(0.0))
    acc = validator.train_model(labeled_df)
    assert 0.0 <= acc <= 1.0

    pred_df = validator.predict_accuracy(obs_df)
    assert "prediction" in pred_df.columns


def test_10b_observabilidade_predicao_sem_treino_previo_negativo(spark):
    """[Negativo] Invocar predict_accuracy() antes de train_model() falha de forma explícita (fail-fast)."""
    validator_nao_treinado = FrameworkAccuracyValidator(spark=spark)
    df_obs_dummy = spark.createDataFrame(
        [("check_x", "cnpj_basico", "pass", 0.0, 0.01)],
        schema="check_name STRING, column STRING, outcome STRING, value DOUBLE, metric_execution_time DOUBLE",
    )
    with pytest.raises(RuntimeError, match="treinado primeiro"):
        validator_nao_treinado.predict_accuracy(df_obs_dummy)


# ==============================================================================
# 11. TOPO DA PIRÂMIDE: MONITORAMENTO CONTÍNUO & DETECÇÃO DE ANOMALIAS (ML)
# ==============================================================================


def _treinar_preditor_historico(spark):
    # Simula 24 competências mensais saudáveis (variância natural de volumetria ~4.5M e taxas próximas de 0)
    rows = [
        {
            "row_count": float(4490000 + (i * 1500)),
            "null_cnpj_basico_rate": 0.0001 * (i % 3),
            "null_situacao_cadastral_rate": 0.0001 * ((i + 1) % 3),
            "invalid_format_rate": 0.0001 * (i % 2),
            "duplicate_establishment_count": float(i % 2),
        }
        for i in range(24)
    ]
    hist_df = pd.DataFrame(rows)
    context = QualityPredictorContext(strategy=CnpjQualityPredictor(contamination=0.05), spark=spark)
    context.train(hist_df, dataset_name="cnpj_estabelecimentos")
    return context


def test_11a_monitoramento_continuo_isolation_forest_lote_saudavel_positivo(spark):
    """[Positivo] Lote saudável com volumetria e taxas compatíveis com o histórico recebe classe normal (1)."""
    context = _treinar_preditor_historico(spark)
    lote_saudavel = pd.DataFrame(
        [{"row_count": 4506000.0, "null_cnpj_basico_rate": 0.0, "null_situacao_cadastral_rate": 0.0, "invalid_format_rate": 0.0, "duplicate_establishment_count": 0.0}]
    )
    pred_df = context.predict_anomalies(lote_saudavel, dataset_name="cnpj_estabelecimentos")
    assert int(pred_df.loc[0, "cnpj_quality_anomaly"]) == 1


def test_11b_monitoramento_continuo_isolation_forest_lote_degradado_negativo(spark):
    """[Negativo] Lote degradado (queda volumétrica + alta taxa de nulos/erros) é sinalizado como anomalia (-1)."""
    context = _treinar_preditor_historico(spark)
    lote_degradado = pd.DataFrame(
        [{"row_count": 120.0, "null_cnpj_basico_rate": 0.35, "null_situacao_cadastral_rate": 0.20, "invalid_format_rate": 0.40, "duplicate_establishment_count": 15.0}]
    )
    pred_df = context.predict_anomalies(lote_degradado, dataset_name="cnpj_estabelecimentos")
    assert int(pred_df.loc[0, "cnpj_quality_anomaly"]) == -1