# metrics_process/governance/framework_accuracy_validator.py

import os
from typing import Any, Dict, List, Optional
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from soda.scan import Scan


def run_cnpj_soda_scan(
    data_source_name: str,
    check_yaml_path: str = "soda_checks/cnpj_estabelecimentos_checks.yml",
    config_yaml_path: str = "configuration.yml",
    spark_df: Optional[DataFrame] = None,
    dataset_view_name: str = "cnpj_estabelecimentos",
) -> Dict[str, Any]:
    """
    Executa a varredura declarativa de contratos de dados do CNPJ via Soda Core.
    Suporta tanto fontes configuradas em arquivo YAML quanto DataFrames PySpark em memória.
    """
    scan = Scan()
    scan.set_data_source_name(data_source_name)

    if spark_df is not None:
        spark_df.createOrReplaceTempView(dataset_view_name)
        scan.add_spark_session(spark_df.sparkSession, data_source_name=data_source_name)
    elif os.path.exists(config_yaml_path):
        scan.add_configuration_yaml_file(config_yaml_path)
    else:
        raise FileNotFoundError(
            f"Arquivo de configuração '{config_yaml_path}' não encontrado e nenhum DataFrame Spark foi fornecido."
        )

    if not os.path.exists(check_yaml_path):
        raise FileNotFoundError(f"Arquivo de contrato SodaCL não encontrado: '{check_yaml_path}'")

    scan.add_sodacl_yaml_file(check_yaml_path)
    scan.execute()

    has_failures = scan.has_check_fails()
    scan_results = scan.get_scan_results()
    print(f"[A.L.I.C.E. | CNPJ] Falhas detectadas na varredura: {has_failures}")

    return scan_results


class FrameworkAccuracyValidator:
    """
    Usa um modelo de ML (Random Forest) integrado às varreduras declarativas do Soda Core
    para validar a acurácia do framework A.L.I.C.E. sobre a base oficial de CNPJ,
    ajudando a calibrar thresholds e evitar falsos positivos/negativos.
    """

    def __init__(self, spark: SparkSession, features: Optional[List[str]] = None):
        self.spark = spark
        self.model = None
        self.assembler: Optional[VectorAssembler] = None

        self.features: List[str] = features or [
            "value",
            "metric_execution_time",
        ]

        self._setup_features()

    def _setup_features(self) -> None:
        """(Privado) Define e prepara o VectorAssembler para o modelo de ML."""
        if not self.features:
            raise ValueError("A lista de features não pode estar vazia.")

        self.assembler = VectorAssembler(
            inputCols=self.features,
            outputCol="features_vector",
            handleInvalid="keep",
        )

    def execute_cnpj_contract_scan(
        self,
        data_source_name: str = "spark_df",
        check_yaml_path: str = "soda_checks/cnpj_estabelecimentos_checks.yml",
        config_yaml_path: str = "configuration.yml",
        spark_df: Optional[DataFrame] = None,
        dataset_view_name: str = "cnpj_estabelecimentos",
    ) -> Dict[str, Any]:
        """Executa o contrato oficial de CNPJ via Soda Core e retorna os resultados estruturados."""
        return run_cnpj_soda_scan(
            data_source_name=data_source_name,
            check_yaml_path=check_yaml_path,
            config_yaml_path=config_yaml_path,
            spark_df=spark_df,
            dataset_view_name=dataset_view_name,
        )

    def soda_results_to_dataframe(self, scan_results: Dict[str, Any]) -> DataFrame:
        """
        Converte o dicionário de saída do Soda Core em um DataFrame PySpark
        compatível com o pipeline de calibração e predição de acurácia.
        """
        checks = scan_results.get("checks", [])
        rows = []
        for chk in checks:
            diagnostics = chk.get("diagnostics", {}) or {}
            raw_value = diagnostics.get("value")
            if raw_value is None:
                raw_value = 1.0 if chk.get("outcome") == "fail" else 0.0

            rows.append(
                {
                    "check_name": str(chk.get("name", "unnamed_check")),
                    "column": str(chk.get("column", "")),
                    "outcome": str(chk.get("outcome", "unknown")),
                    "value": float(raw_value),
                    "metric_execution_time": float(chk.get("executionTime", 0.0) or 0.0),
                }
            )

        if not rows:
            return self.spark.createDataFrame(
                [],
                schema="check_name STRING, column STRING, outcome STRING, value DOUBLE, metric_execution_time DOUBLE",
            )

        return self.spark.createDataFrame(rows)

    def train_model(self, labeled_results_df: DataFrame) -> float:
        """
        Treina o modelo de classificação para calibração de regras.
        labeled_results_df deve conter as colunas definidas em self.features e 'true_label'.
        """
        if not self.assembler:
            raise RuntimeError("O VectorAssembler não foi inicializado. Verifique _setup_features().")

        clean_df = labeled_results_df.dropna(subset=self.features + ["true_label"]).withColumn(
            "true_label", F.col("true_label").cast("double")
        )

        data = self.assembler.transform(clean_df)
        training_data, test_data = data.randomSplit([0.7, 0.3], seed=42)

        rf = RandomForestClassifier(
            labelCol="true_label",
            featuresCol="features_vector",
            numTrees=10,
            seed=42,
        )
        self.model = rf.fit(training_data)

        accuracy = 0.0
        if test_data.count() > 0:
            predictions = self.model.transform(test_data)
            evaluator = MulticlassClassificationEvaluator(
                labelCol="true_label",
                predictionCol="prediction",
                metricName="accuracy",
            )
            accuracy = float(evaluator.evaluate(predictions))
            print(f"[A.L.I.C.E. | Governance] Acurácia do modelo de calibração no set de teste: {accuracy:.4f}")

        print("[A.L.I.C.E. | Governance] Modelo de calibração treinado com sucesso.")
        return accuracy

    def predict_accuracy(self, new_results_df: DataFrame) -> DataFrame:
        """Aplica o modelo treinado para prever a confiabilidade/acurácia de novos resultados."""
        if not self.model or not self.assembler:
            raise RuntimeError("O modelo precisa ser treinado primeiro antes de executar predições.")

        clean_df = new_results_df.fillna(0.0, subset=self.features)
        data = self.assembler.transform(clean_df)
        predictions = self.model.transform(data)

        return predictions.drop("features_vector")
