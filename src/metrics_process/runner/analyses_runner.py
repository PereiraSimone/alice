# src/metrics_process/runner/analyses_runner.py
import json
import os
import time
from typing import Any, Dict, List, Optional

from pyspark.sql import DataFrame, SparkSession
from config.spark import Logging
from metrics_process.functions.data_transformer import DataTransformer
from metrics_process.functions.file_reader import FileReader
from metrics_process.functions.metrics_store_writer import export_metrics
from metrics_process.functions.report_writer import ReportWriter
from metrics_process.metrics_modules.monitoring.reports import Reports
from metrics_process.metrics_modules.qualitative_metrics.accuracy import DataAccuracy
from metrics_process.metrics_modules.qualitative_metrics.completeness import DataCompleteness
from metrics_process.metrics_modules.qualitative_metrics.consistency import DataConsistency
from metrics_process.metrics_modules.qualitative_metrics.validity import DataValidity
from metrics_process.metrics_modules.quantitative_metrics.bulk import Bulk
from metrics_process.metrics_modules.quantitative_metrics.distribution import DataDistribution
from metrics_process.metrics_modules.quantitative_metrics.outliers import DataOutliers
from metrics_process.model.dataset import Dataset

try:
    from soda.scan import Scan
except ImportError:
    Scan = None


class AnalysesRunner:
    """
    Orquestrador de execução em runtime do Framework A.L.I.C.E.
    (Adaptive Logic for Ingestion and Continuous Evaluation).

    Executa o pipeline em duas fases:
    - Fase 1 (Quality Gate & Circuit-Breaker Declarativo): Validações em memória via
      `soda-core-spark-df==3.3.2` diretamente sobre a SparkSession ativa.
    - Fase 2 (Data Profiling & Métricas Quantitativas/Qualitativas): Executa transformações
      declarativas e avalia thresholds (`threshold_fail` / `threshold_success`) em PySpark.
    """

    def __init__(
        self,
        spark: SparkSession,
        config_base_path: str,
        datasets: List[str],
        output_path: Optional[str] = None,
        soda_checks_dir: str = "/app/soda_checks",
        enable_circuit_breaker: bool = True,
    ):
        self.spark = spark
        self.config_base_path = config_base_path
        self.datasets_to_run = datasets
        self.output_path = output_path
        self.soda_checks_dir = soda_checks_dir
        self.enable_circuit_breaker = enable_circuit_breaker
        self.file_reader = FileReader(spark)
        self.transformer = DataTransformer()
        self.reports = Reports()
        self.report_writer = ReportWriter(spark) if self.output_path else None

    def _load_dataset_config(self, dataset_name: str) -> Optional[Dict[str, Any]]:
        config_path = os.path.join(self.config_base_path, f"{dataset_name}.json")
        try:
            with open(config_path, "r", encoding="utf-8") as f:
                return json.load(f)
        except Exception as e:
            Logging.error(f"Falha ao carregar configuração para '{dataset_name}' em {config_path}: {e}")
            return None

    def _apply_transformations(self, df: DataFrame, transformations: List[Dict[str, Any]]) -> DataFrame:
        """Aplica as transformações declarativas definidas no JSON do dataset."""
        if not transformations:
            return df
        current_df = df
        for step in transformations:
            method_name = step.get("method")
            args = step.get("args", {})
            if not method_name:
                continue
            if hasattr(self.transformer, method_name):
                func = getattr(self.transformer, method_name)
                current_df = func(current_df, **args)
            else:
                Logging.warning(f"Método de transformação '{method_name}' não encontrado em DataTransformer.")
        return current_df

    def _run_soda_checks(self, dataset_name: str, temp_view_name: str) -> bool:
        """
        Executa os contratos declarativos YAML com `soda-core-spark-df==3.3.2` em memória
        sobre a SparkSession ativa, atuando como Circuit-Breaker (Frente 2 da monografia).
        """
        Logging.info(
            f"--- FASE 1 [A.L.I.C.E. Quality Gate]: Executando Soda Core (soda-core-spark-df) para '{temp_view_name}' ---"
        )

        candidate_paths = [
            os.path.join(self.soda_checks_dir, f"{dataset_name}_checks.yml"),
            os.path.join(self.soda_checks_dir, f"{dataset_name}_checks.yaml"),
            os.path.join("soda_checks", f"{dataset_name}_checks.yml"),
            os.path.join("soda_checks", f"operadoras_ativas_checks.yml"),
        ]
        soda_checks_path = next((p for p in candidate_paths if os.path.exists(p)), None)

        if not soda_checks_path:
            Logging.warning(
                f"Arquivo de contrato SodaCL não encontrado para '{dataset_name}'. Pulando Fase 1."
            )
            return True

        if Scan is None:
            Logging.error(
                "Biblioteca 'soda-core-spark-df==3.3.2' não encontrada no ambiente Python."
            )
            return False

        try:
            scan = Scan()
            scan.set_verbose(True)
            scan.set_data_source_name("spark_dq")
            scan.add_spark_session(self.spark, data_source_name="spark_dq")
            scan.add_sodacl_yaml_files(soda_checks_path)

            exit_code = scan.execute()
            scan_results = scan.get_scan_results()
            export_metrics(f"alice_soda_checks_{dataset_name}", scan_results)

            if scan.has_check_fails() or scan.has_error_logs() or exit_code != 0:
                Logging.error(
                    f"[CIRCUIT-BREAKER ACIONADO] Validações críticas do contrato SodaCL falharam para "
                    f"'{dataset_name}' (Exit Code {exit_code}). Interrompendo propagação do dataset."
                )
                Logging.error(scan.get_logs_text())
                return False

            Logging.info(
                f"[QUALITY GATE APROVADO] Todas as regras do contrato SodaCL passaram para '{dataset_name}'."
            )
            return True

        except Exception as e:
            Logging.error(f"Erro crítico ao executar Scan em memória do Soda Core para '{dataset_name}': {e}", exc_info=True)
            return False

    @staticmethod
    def _evaluate_threshold(
        value: Optional[float],
        threshold_fail: Optional[float],
        threshold_success: Optional[float],
    ) -> str:
        """
        Avalia o resultado medido frente aos limiares declarados no contrato JSON:
        - Se apenas threshold_fail for definido (ex: % de nulos ou outliers), valores > threshold_fail reprovam (FAIL).
        - Se threshold_success >= threshold_fail (ex: % de validade ou completude), valores < threshold_success reprovam (FAIL).
        """
        if value is None or not isinstance(value, (int, float)):
            return "INFO"

        if threshold_fail is not None and threshold_success is not None:
            if threshold_success >= threshold_fail:
                if value < threshold_fail:
                    return "FAIL"
                if value < threshold_success:
                    return "WARN"
                return "SUCCESS"
            else:
                if value > threshold_fail:
                    return "FAIL"
                if value > threshold_success:
                    return "WARN"
                return "SUCCESS"

        if threshold_fail is not None:
            return "FAIL" if value > threshold_fail else "SUCCESS"

        if threshold_success is not None:
            return "FAIL" if value < threshold_success else "SUCCESS"

        return "SUCCESS"

    def _execute_advanced_validations(self, df: DataFrame, validations: List[Dict[str, Any]], source_name: str) -> bool:
        Logging.info(f"--- FASE 2 [A.L.I.C.E. Data Profiling]: Executando Validações Avançadas para '{source_name}' ---")
        if df is None or not validations:
            return True

        has_critical_failure = False

        for rule in validations:
            if not rule.get("active", True):
                continue

            metric_type = rule.get("validation_type")
            metric_name = rule.get("metric")
            column = rule.get("column")
            args = dict(rule.get("args") or {})
            threshold_fail = rule.get("threshold_fail")
            threshold_success = rule.get("threshold_success")
            alert_level = str(rule.get("alert_level", "INFO")).upper()

            start_ts = time.perf_counter()
            try:
                if metric_type in ("DataCompleteness", "DataOutliers", "DataDistribution") and not column:
                    raise ValueError(f"A classe '{metric_type}' exige o parâmetro 'column'.")

                metric_class_map = {
                    "DataCompleteness": lambda: DataCompleteness(df, column),
                    "DataValidity": lambda: DataValidity(df),
                    "DataConsistency": lambda: DataConsistency(df),
                    "DataAccuracy": lambda: DataAccuracy(df),
                    "DataOutliers": lambda: DataOutliers(df, column),
                    "DataDistribution": lambda: DataDistribution(df, column),
                    "Bulk": lambda: Bulk(df),
                }

                factory = metric_class_map.get(metric_type)
                if not factory:
                    raise AttributeError(f"Tipo de validação desconhecido: '{metric_type}'")

                metric_instance = factory()
                metric_method = getattr(metric_instance, metric_name)

                # Injeta 'column' caso o método espere 'column' ou 'columns' e não esteja em args
                if metric_type in ("DataValidity", "DataConsistency", "DataAccuracy", "Bulk") and column:
                    import inspect
                    sig = inspect.signature(metric_method)
                    if "column" in sig.parameters and "column" not in args:
                        args["column"] = column
                    elif "columns" in sig.parameters and "columns" not in args:
                        args["columns"] = column

                result_value = metric_method(**args) if args else metric_method()
                elapsed = round(time.perf_counter() - start_ts, 4)

                numeric_val = float(result_value) if isinstance(result_value, (int, float)) else None
                status = self._evaluate_threshold(numeric_val, threshold_fail, threshold_success)

                if status == "FAIL" and alert_level == "CRITICAL":
                    has_critical_failure = True

                report_content = {
                    "source": source_name,
                    "column": column or "N/A",
                    "metric": f"{metric_type}.{metric_name}",
                    "value": numeric_val,
                    "status": status,
                    "threshold_fail": threshold_fail,
                    "threshold_success": threshold_success,
                    "metric_execution_time": elapsed,
                }
                self.reports.add_report({"content": report_content})
                Logging.info(
                    f"[{status}] Métrica '{metric_type}.{metric_name}' na coluna '{column}': "
                    f"valor={result_value} (tempo={elapsed}s)"
                )

            except Exception as e:
                elapsed = round(time.perf_counter() - start_ts, 4)
                Logging.error(f"Falha na métrica '{metric_name}' para '{column}'. Erro: {e}")
                self.reports.add_report(
                    {
                        "content": {
                            "source": source_name,
                            "column": column or "N/A",
                            "metric": f"{metric_type}.{metric_name}",
                            "value": None,
                            "status": "FAIL",
                            "threshold_fail": threshold_fail,
                            "threshold_success": threshold_success,
                            "metric_execution_time": elapsed,
                            "error_message": str(e),
                        }
                    }
                )

        return not has_critical_failure

    def run_validation(self) -> None:
        Logging.info(f"Iniciando validação A.L.I.C.E. para os datasets: {self.datasets_to_run}")

        for dataset_name in self.datasets_to_run:
            self.reports.clear_reports()
            Logging.info(f"================= Processando dataset: {dataset_name} =================")

            config = self._load_dataset_config(dataset_name)
            if not config:
                continue

            dataset_obj = Dataset.from_dict(config)
            df = self.file_reader.read(dataset_obj)
            if df is None:
                continue

            if dataset_obj.transformations:
                Logging.info(f"Aplicando {len(dataset_obj.transformations)} transformações declarativas...")
                df = self._apply_transformations(df, dataset_obj.transformations)

            temp_view_name = f"{dataset_name}_view"
            df.createOrReplaceTempView(temp_view_name)
            Logging.info(f"DataFrame carregado e visão temporária '{temp_view_name}' registrada na SparkSession.")

            soda_passed = self._run_soda_checks(dataset_name, temp_view_name)

            if not soda_passed and self.enable_circuit_breaker:
                df.unpersist()
                self.spark.catalog.dropTempView(temp_view_name)
                raise RuntimeError(
                    f"[A.L.I.C.E. CIRCUIT-BREAKER] Execução interrompida por violação de contrato SodaCL no dataset '{dataset_name}'."
                )

            advanced_passed = self._execute_advanced_validations(df, config.get("validations", []), dataset_name)

            Logging.info(self.reports.generate_text_report())
            if self.output_path and self.report_writer:
                dataset_output_path = os.path.join(self.output_path, dataset_name)
                self.report_writer.write_as_parquet(self.reports, dataset_output_path)

            df.unpersist()
            self.spark.catalog.dropTempView(temp_view_name)

            if not advanced_passed and self.enable_circuit_breaker:
                raise RuntimeError(
                    f"[A.L.I.C.E. CIRCUIT-BREAKER] Reprovação crítica nas métricas avançadas de qualidade para '{dataset_name}'."
                )

        Logging.info("Todos os datasets foram processados e auditados pelo motor A.L.I.C.E.")
