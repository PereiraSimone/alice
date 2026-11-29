import argparse
import pandas as pd
from pyspark.sql import SparkSession

from src.governance.framework_accuracy_validator import FrameworkAccuracyValidator
from src.governance.quality_predictor_strategy import (
    CnpjQualityPredictor,
    QualityPredictorContext,
)


def build_spark_session(app_name: str = "ALICE_CNPJ_Analyses") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Análise de qualidade e predição - A.L.I.C.E.")
    parser.add_argument("--config-path", type=str, default="src/config/metrics_process/config.py")
    parser.add_argument("--datasets", type=str, default="cnpj_estabelecimentos")
    parser.add_argument("--output-path", type=str, default="output/cnpj")
    args, _ = parser.parse_known_args()

    spark = build_spark_session()
    try:
        sample_cnpj_df = spark.createDataFrame(
            [
                ("12ABC345", "0001", "99", "1", "02", "SP"),
                ("00000191", "0001", "55", "1", "02", "DF"),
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
            spark_df=sample_cnpj_df,
            dataset_view_name="cnpj_estabelecimentos",
        )
        results_df = validator.soda_results_to_dataframe(scan_results)
        results_df.show(truncate=False)

        hist_df = pd.DataFrame(
            [
                {
                    "row_count": 4500000.0,
                    "null_cnpj_basico_rate": 0.0,
                    "null_situacao_cadastral_rate": 0.0,
                    "invalid_format_rate": 0.0,
                    "duplicate_establishment_count": 0.0,
                },
                {
                    "row_count": 4510000.0,
                    "null_cnpj_basico_rate": 0.0,
                    "null_situacao_cadastral_rate": 0.0,
                    "invalid_format_rate": 0.0,
                    "duplicate_establishment_count": 0.0,
                },
            ]
        )
        curr_df = pd.DataFrame(
            [
                {
                    "row_count": 120.0,
                    "null_cnpj_basico_rate": 0.0,
                    "null_situacao_cadastral_rate": 0.0,
                    "invalid_format_rate": 0.0,
                    "duplicate_establishment_count": 0.0,
                }
            ]
        )

        context = QualityPredictorContext(strategy=CnpjQualityPredictor(), spark=spark)
        context.train(hist_df, dataset_name="cnpj_estabelecimentos")
        predictions = context.predict_anomalies(curr_df, dataset_name="cnpj_estabelecimentos")
        print(predictions.to_dict(orient="records"))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()