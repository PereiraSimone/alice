# tests/test_alice_cnpj_quality.py

import pandas as pd
import pytest
from pyspark.sql import SparkSession

from src.governance.framework_accuracy_validator import FrameworkAccuracyValidator
from src.governance.quality_predictor_strategy import (
    CnpjQualityPredictor,
    QualityPredictorContext,
)


@pytest.fixture(scope="session")
def spark():
    session = (
        SparkSession.builder.appName("ALICE_CNPJ_TestSuite")
        .master("local[2]")
        .getOrCreate()
    )
    yield session
    session.stop()


def test_sucesso_contrato_cnpj_alfanumerico_e_numerico(spark):
    """
    Teste de Sucesso (Happy Path):
    - Valida registros aderentes ao contrato oficial de CNPJ (numérico legado e alfanumérico IN RFB 2.229/2024).
    - Confirma que o Soda Core não aciona falha (hasCheckFails == False).
    - Confirma que o QualityPredictorContext classifica lote saudável como normal (1).
    """
    df_valido = spark.createDataFrame(
        [
            ("12ABC345", "0001", "99", "1", "02", "SP"),
            ("00000191", "0001", "55", "2", "08", "DF"),
        ],
        schema=(
            "cnpj_basico STRING, cnpj_ordem STRING, cnpj_dv STRING, "
            "identificador_matriz_filial STRING, situacao_cadastral STRING, uf STRING"
        ),
    )

    validator = FrameworkAccuracyValidator(spark=spark)
    scan_results = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path="soda_checks/cnpj_estabelecimentos_checks.yaml",
        spark_df=df_valido,
        dataset_view_name="cnpj_estabelecimentos",
    )

    assert not any(c.get("outcome") == "fail" for c in scan_results.get("checks", [])) and not scan_results.get("hasErrors"), f"Falha inesperada no Soda Core: {scan_results}"

    hist_df = pd.DataFrame(
        [
            {"row_count": 4500000.0, "null_cnpj_basico_rate": 0.0, "null_situacao_cadastral_rate": 0.0, "invalid_format_rate": 0.0, "duplicate_establishment_count": 0.0},
            {"row_count": 4510000.0, "null_cnpj_basico_rate": 0.0, "null_situacao_cadastral_rate": 0.0, "invalid_format_rate": 0.0, "duplicate_establishment_count": 0.0},
            {"row_count": 4495000.0, "null_cnpj_basico_rate": 0.0, "null_situacao_cadastral_rate": 0.0, "invalid_format_rate": 0.0, "duplicate_establishment_count": 0.0},
        ]
    )
    curr_saudavel = pd.DataFrame(
        [
            {"row_count": 4505000.0, "null_cnpj_basico_rate": 0.0, "null_situacao_cadastral_rate": 0.0, "invalid_format_rate": 0.0, "duplicate_establishment_count": 0.0}
        ]
    )

    context = QualityPredictorContext(strategy=CnpjQualityPredictor(contamination=0.05), spark=spark)
    context.train(hist_df, dataset_name="cnpj_estabelecimentos")
    pred_df = context.predict_anomalies(curr_saudavel, dataset_name="cnpj_estabelecimentos")

    assert int(pred_df.loc[0, "cnpj_quality_anomaly"]) == 1


def test_insucesso_contrato_cnpj_violacao_circuit_breaker(spark):
    """
    Teste de Insucesso (Circuit-Breaker / Detecção de Anomalias):
    - Injeta violações críticas: cnpj_basico nulo, formato inválido no DV e situação cadastral fora do domínio.
    - Confirma que o Soda Core bloqueia a carga (hasCheckFails == True).
    - Confirma que o QualityPredictorContext detecta anomalia preditiva (-1) diante de degradação severa.
    """
    df_invalido = spark.createDataFrame(
        [
            (None, "0001", "99", "1", "02", "SP"),       # Viola completude (cnpj_basico nulo)
            ("12ABC345", "0001", "AB", "9", "99", "SP"), # Viola regex DV numérico e domínios matriz/situação
        ],
        schema=(
            "cnpj_basico STRING, cnpj_ordem STRING, cnpj_dv STRING, "
            "identificador_matriz_filial STRING, situacao_cadastral STRING, uf STRING"
        ),
    )

    validator = FrameworkAccuracyValidator(spark=spark)
    scan_results = validator.execute_cnpj_contract_scan(
        data_source_name="spark_df",
        check_yaml_path="soda_checks/cnpj_estabelecimentos_checks.yaml",
        spark_df=df_invalido,
        dataset_view_name="cnpj_estabelecimentos",
    )

    assert any(c.get("outcome") == "fail" for c in scan_results.get("checks", [])), "O Circuit-Breaker do Soda Core deveria ter reprovado o lote inválido."

    hist_df = pd.DataFrame(
        [
            {"row_count": 4500000.0, "null_cnpj_basico_rate": 0.0, "null_situacao_cadastral_rate": 0.0, "invalid_format_rate": 0.0, "duplicate_establishment_count": 0.0},
            {"row_count": 4510000.0, "null_cnpj_basico_rate": 0.0, "null_situacao_cadastral_rate": 0.0, "invalid_format_rate": 0.0, "duplicate_establishment_count": 0.0},
            {"row_count": 4495000.0, "null_cnpj_basico_rate": 0.0, "null_situacao_cadastral_rate": 0.0, "invalid_format_rate": 0.0, "duplicate_establishment_count": 0.0},
            {"row_count": 4508000.0, "null_cnpj_basico_rate": 0.0, "null_situacao_cadastral_rate": 0.0, "invalid_format_rate": 0.0, "duplicate_establishment_count": 0.0},
        ]
    )
    curr_anomalo = pd.DataFrame(
        [
            {"row_count": 150.0, "null_cnpj_basico_rate": 0.45, "null_situacao_cadastral_rate": 0.30, "invalid_format_rate": 0.50, "duplicate_establishment_count": 25.0}
        ]
    )

    context = QualityPredictorContext(strategy=CnpjQualityPredictor(contamination=0.05), spark=spark)
    context.train(hist_df, dataset_name="cnpj_estabelecimentos")
    pred_df = context.predict_anomalies(curr_anomalo, dataset_name="cnpj_estabelecimentos")

    assert int(pred_df.loc[0, "cnpj_quality_anomaly"]) == -1