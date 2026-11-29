import argparse
import pandas as pd
from pyspark.sql import SparkSession

from src.governance.quality_predictor_strategy import (
    CnpjQualityPredictor,
    QualityPredictorContext,
)


def build_spark_session(app_name: str = "ALICE_CNPJ_Training") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Treinamento de modelos de qualidade de dados - A.L.I.C.E.")
    parser.add_argument("--config-path", type=str, default="src/config/metrics_process/config.py")
    parser.add_argument("--datasets", type=str, default="cnpj_estabelecimentos")
    parser.add_argument("--output-path", type=str, default="output/cnpj")
    args, _ = parser.parse_known_args()

    spark = build_spark_session()
    try:
        historical_sample = pd.DataFrame(
            [
                {
                    "row_count": 4500000.0,
                    "null_cnpj_basico_rate": 0.0,
                    "null_situacao_cadastral_rate": 0.0,
                    "invalid_format_rate": 0.0,
                    "duplicate_establishment_count": 0.0,
                },
                {
                    "row_count": 4520000.0,
                    "null_cnpj_basico_rate": 0.0,
                    "null_situacao_cadastral_rate": 0.0001,
                    "invalid_format_rate": 0.0,
                    "duplicate_establishment_count": 0.0,
                },
                {
                    "row_count": 4495000.0,
                    "null_cnpj_basico_rate": 0.0,
                    "null_situacao_cadastral_rate": 0.0,
                    "invalid_format_rate": 0.0002,
                    "duplicate_establishment_count": 0.0,
                },
            ]
        )

        context = QualityPredictorContext(strategy=CnpjQualityPredictor(), spark=spark)
        context.train(historical_sample, dataset_name="cnpj_estabelecimentos")
        print(f"[A.L.I.C.E.] Treinamento concluído para '{args.datasets}'. Saída alvo: '{args.output_path}'.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()