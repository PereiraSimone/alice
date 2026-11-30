import argparse
from datetime import datetime, timezone
import html
import json
import os
import sys
from typing import Any, Dict, List, Optional
import pandas as pd
from pyspark.sql import DataFrame, SparkSession

from src.governance.framework_accuracy_validator import FrameworkAccuracyValidator
from src.governance.quality_predictor_strategy import (
    CnpjQualityPredictor,
    QualityPredictorContext,
)


def is_databricks_environment() -> bool:
    """Detecta se a execução ocorre dentro de um cluster Databricks."""
    return bool(os.environ.get("DATABRICKS_RUNTIME_VERSION"))


def build_spark_session(app_name: str = "ALICE_CNPJ_Analyses") -> SparkSession:
    """
    Reutiliza a SparkSession nativa no Databricks; fora dele (Docker/local),
    inicializa sessão local.
    """
    active = SparkSession.getActiveSession()
    if active is not None:
        return active
    if is_databricks_environment():
        return SparkSession.builder.appName(app_name).getOrCreate()
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .getOrCreate()
    )


def translate_anomaly_prediction(pred_value: int) -> str:
    """Traduz a saída numérica do IsolationForest (1 / -1) para status legível."""
    if int(pred_value) == -1:
        return "ANOMALIA DETECTADA (Degradação severa / Desvio de padrão histórico)"
    return "NORMAL (Dentro do padrão histórico)"


def format_quadro6_report(
    scan_results: Dict[str, Any],
    dataset_name: str,
    contract_path: str,
    ml_predictions: List[Dict[str, Any]],
    environment: str = "docker-local",
) -> Dict[str, Any]:
    """
    Estrutura os resultados do Soda Core e do IsolationForest no padrão de auditoria
    do Quadro 6 da monografia (Seção 4.2 - Evidence Log & Circuit-Breaker).
    """
    checks = scan_results.get("checks", []) or []
    rows: List[Dict[str, Any]] = []
    fail_count = 0
    pass_count = 0

    for chk in checks:
        outcome = str(chk.get("outcome", "unknown")).lower()
        if outcome == "fail":
            fail_count += 1
            acao = "BLOCK (Exit Code 1)"
        elif outcome == "pass":
            pass_count += 1
            acao = "ALLOW"
        else:
            acao = outcome.upper()

        diagnostics = chk.get("diagnostics", {}) or {}
        raw_value = diagnostics.get("value")
        if raw_value is None:
            raw_value = 1.0 if outcome == "fail" else 0.0

        rows.append(
            {
                "check_name": str(chk.get("name", "unnamed_check")),
                "column": str(chk.get("column") or "-"),
                "outcome": outcome.upper(),
                "value": float(raw_value),
                "metric_execution_time_ms": round(float(chk.get("executionTime", 0.0) or 0.0), 2),
                "action": acao,
            }
        )

    has_failures = fail_count > 0 or bool(scan_results.get("hasErrors"))
    decision = "BLOCK (Exit Code 1)" if has_failures else "PASS (Promoção Liberada)"

    formatted_ml: List[Dict[str, Any]] = []
    for item in ml_predictions:
        pred_code = int(item.get("cnpj_quality_anomaly", 1))
        formatted_ml.append(
            {
                "row_count": item.get("row_count"),
                "null_cnpj_basico_rate": item.get("null_cnpj_basico_rate"),
                "null_situacao_cadastral_rate": item.get("null_situacao_cadastral_rate"),
                "invalid_format_rate": item.get("invalid_format_rate"),
                "duplicate_establishment_count": item.get("duplicate_establishment_count"),
                "anomaly_code": pred_code,
                "anomaly_status": translate_anomaly_prediction(pred_code),
                "anomaly_score": round(float(item.get("anomaly_score", 0.0)), 4),
            }
        )

    return {
        "framework": "A.L.I.C.E. (Adaptive Logic for Ingestion and Continuous Evaluation)",
        "reference": "Monografia USP/PECE 2026 - Seção 4.2 Quadro 6 (Audit & Circuit-Breaker)",
        "environment": environment,
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "dataset": dataset_name,
        "contract_path": contract_path,
        "summary": {
            "total_checks": len(rows),
            "passed": pass_count,
            "failed": fail_count,
            "circuit_breaker_decision": decision,
        },
        "checks": rows,
        "ml_predictive_monitoring": formatted_ml,
    }


def print_quadro6_console(report: Dict[str, Any]) -> None:
    """Imprime o relatório formatado do Quadro 6 no stdout para auditoria em terminal/Docker."""
    summary = report["summary"]
    sep = "=" * 96
    sub_sep = "-" * 96

    print(f"\n{sep}")
    print("  [A.L.I.C.E. | AUDITORIA DE CONTRATO & CIRCUIT-BREAKER — QUADRO 6]")
    print(sep)
    print(f"  Ambiente         : {report['environment']}")
    print(f"  Dataset          : {report['dataset']}")
    print(f"  Contrato SodaCL  : {report['contract_path']}")
    print(f"  Timestamp (UTC)  : {report['timestamp_utc']}")
    print(
        f"  Checks Avaliados : {summary['total_checks']} "
        f"(PASS: {summary['passed']} | FAIL: {summary['failed']})"
    )
    print(f"  Decisão          : {summary['circuit_breaker_decision']}")
    print(sub_sep)
    print(f"  {'CHECK':<46} | {'COLUNA':<18} | {'STATUS':<6} | {'VALOR':>7} | {'AÇÃO'}")
    print(sub_sep)
    for row in report["checks"]:
        chk_name = row["check_name"][:45]
        col = row["column"][:18]
        print(
            f"  {chk_name:<46} | {col:<18} | {row['outcome']:<6} | "
            f"{row['value']:>7.2f} | {row['action']}"
        )

    if summary["failed"] > 0:
        print(sub_sep)
        print(
            "  [ODCS / GOVERNANÇA] ALERTA: Violação de contrato detectada. "
            "Circuit-Breaker acionado para impedir propagação de data bugs à Silver/Gold."
        )

    print(sub_sep)
    print("  [MONITORAMENTO PREDITIVO — IsolationForest (CnpjQualityPredictor)]")
    for idx, ml in enumerate(report["ml_predictive_monitoring"], start=1):
        print(
            f"  Lote #{idx} | row_count={ml['row_count']} | "
            f"score={ml['anomaly_score']:+.4f} | "
            f"classe={ml['anomaly_code']} -> {ml['anomaly_status']}"
        )
    print(f"{sep}\n")


def save_quadro6_artifacts(report: Dict[str, Any], output_dir: str) -> Dict[str, str]:
    """
    Persiste as evidências do Quadro 6 em JSON e HTML no diretório de saída
    (funciona em /app/data/output no Docker ou em /Volumes/... no Databricks Unity Catalog).
    """
    os.makedirs(output_dir, exist_ok=True)
    json_path = os.path.join(output_dir, "quadro6_auditoria_alice.json")
    html_path = os.path.join(output_dir, "quadro6_auditoria_alice.html")

    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(report, f, ensure_ascii=False, indent=2)

    summary = report["summary"]
    badge_color = "#b91c1c" if summary["failed"] > 0 else "#15803d"

    check_rows_html = "\n".join(
        f"<tr>"
        f"<td>{html.escape(r['check_name'])}</td>"
        f"<td><code>{html.escape(r['column'])}</code></td>"
        f"<td style='font-weight:700;color:{'#b91c1c' if r['outcome'] == 'FAIL' else '#15803d'}'>{html.escape(r['outcome'])}</td>"
        f"<td>{r['value']:.2f}</td>"
        f"<td>{r['metric_execution_time_ms']:.2f} ms</td>"
        f"<td>{html.escape(r['action'])}</td>"
        f"</tr>"
        for r in report["checks"]
    )

    ml_rows_html = "\n".join(
        f"<tr>"
        f"<td>{m['row_count']}</td>"
        f"<td>{m['null_cnpj_basico_rate']}</td>"
        f"<td>{m['invalid_format_rate']}</td>"
        f"<td>{m['anomaly_score']:+.4f}</td>"
        f"<td style='font-weight:700;color:{'#b91c1c' if m['anomaly_code'] == -1 else '#15803d'}'>"
        f"{m['anomaly_code']} ({html.escape(m['anomaly_status'])})</td>"
        f"</tr>"
        for m in report["ml_predictive_monitoring"]
    )

    html_content = f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="UTF-8" />
  <title>A.L.I.C.E. — Auditoria Quadro 6 ({html.escape(report['dataset'])})</title>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 32px; color: #1f2937; background: #f8fafc; }}
    .card {{ background: #ffffff; border: 1px solid #e2e8f0; border-radius: 10px; padding: 24px; margin-bottom: 24px; box-shadow: 0 1px 3px rgba(0,0,0,0.05); }}
    h1 {{ margin-top: 0; font-size: 22px; color: #0f172a; }}
    h2 {{ font-size: 16px; color: #1e293b; border-bottom: 1px solid #e2e8f0; padding-bottom: 8px; }}
    .badge {{ display: inline-block; padding: 4px 10px; border-radius: 999px; color: #fff; font-weight: 700; font-size: 12px; background: {badge_color}; }}
    table {{ width: 100%; border-collapse: collapse; font-size: 13px; margin-top: 12px; }}
    th, td {{ border-bottom: 1px solid #e2e8f0; padding: 8px 10px; text-align: left; }}
    th {{ background: #f1f5f9; color: #334155; font-weight: 600; }}
    code {{ background: #f1f5f9; padding: 2px 6px; border-radius: 4px; }}
  </style>
</head>
<body>
  <div class="card">
    <h1>A.L.I.C.E. — Log de Auditoria &amp; Circuit-Breaker (Quadro 6)</h1>
    <p><strong>Referência:</strong> {html.escape(report['reference'])}</p>
    <p><strong>Ambiente:</strong> <code>{html.escape(report['environment'])}</code> | <strong>Dataset:</strong> <code>{html.escape(report['dataset'])}</code> | <strong>Contrato:</strong> <code>{html.escape(report['contract_path'])}</code></p>
    <p><strong>Timestamp (UTC):</strong> {html.escape(report['timestamp_utc'])}</p>
    <p><strong>Decisão:</strong> <span class="badge">{html.escape(summary['circuit_breaker_decision'])}</span> &nbsp; (Total: {summary['total_checks']} | PASS: {summary['passed']} | FAIL: {summary['failed']})</p>
  </div>
  <div class="card">
    <h2>1. Varredura Declarativa Soda Core (SodaCL)</h2>
    <table>
      <thead><tr><th>Check</th><th>Coluna</th><th>Status</th><th>Valor</th><th>Tempo</th><th>Ação</th></tr></thead>
      <tbody>{check_rows_html}</tbody>
    </table>
  </div>
  <div class="card">
    <h2>2. Monitoramento Preditivo (IsolationForest — CnpjQualityPredictor)</h2>
    <table>
      <thead><tr><th>row_count</th><th>null_cnpj_basico_rate</th><th>invalid_format_rate</th><th>anomaly_score</th><th>Classificação</th></tr></thead>
      <tbody>{ml_rows_html}</tbody>
    </table>
  </div>
</body>
</html>
"""
    with open(html_path, "w", encoding="utf-8") as f:
        f.write(html_content)

    return {"json": json_path, "html": html_path}


def persist_quadro6_delta(spark: SparkSession, report: Dict[str, Any], delta_table: str) -> None:
    """Grava o resumo da auditoria do Quadro 6 em tabela Delta no Unity Catalog (Databricks)."""
    summary = report["summary"]
    ml_first = report["ml_predictive_monitoring"][0] if report["ml_predictive_monitoring"] else {}
    audit_row = [
        {
            "timestamp_utc": report["timestamp_utc"],
            "environment": report["environment"],
            "dataset": report["dataset"],
            "contract_path": report["contract_path"],
            "total_checks": int(summary["total_checks"]),
            "passed_checks": int(summary["passed"]),
            "failed_checks": int(summary["failed"]),
            "circuit_breaker_decision": summary["circuit_breaker_decision"],
            "ml_anomaly_code": int(ml_first.get("anomaly_code", 1)),
            "ml_anomaly_score": float(ml_first.get("anomaly_score", 0.0)),
            "raw_report_json": json.dumps(report, ensure_ascii=False),
        }
    ]
    audit_df = spark.createDataFrame(audit_row)
    audit_df.write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(delta_table)
    print(f"[A.L.I.C.E. | Delta] Auditoria Quadro 6 gravada na tabela: {delta_table}")


def _build_baseline_history() -> pd.DataFrame:
    """Gera série histórica estável (20 lotes) para calibração do IsolationForest."""
    rows = []
    for i in range(20):
        rows.append(
            {
                "row_count": float(4500000 + (i - 10) * 5000),
                "null_cnpj_basico_rate": 0.0001 * (i % 3),
                "null_situacao_cadastral_rate": 0.0001 * (i % 2),
                "invalid_format_rate": 0.0001 * (i % 3),
                "duplicate_establishment_count": float(i % 2),
            }
        )
    return pd.DataFrame(rows)


def _compute_batch_metrics(df: DataFrame) -> pd.DataFrame:
    """Calcula métricas reais do DataFrame PySpark para alimentar o CnpjQualityPredictor."""
    total_rows = float(df.count())
    if total_rows == 0.0:
        return pd.DataFrame(
            [
                {
                    "row_count": 0.0,
                    "null_cnpj_basico_rate": 1.0,
                    "null_situacao_cadastral_rate": 1.0,
                    "invalid_format_rate": 1.0,
                    "duplicate_establishment_count": 0.0,
                }
            ]
        )

    from pyspark.sql import functions as F

    stats = df.agg(
        F.sum(F.when(F.col("cnpj_basico").isNull(), 1).otherwise(0)).alias("null_cnpj"),
        F.sum(F.when(F.col("situacao_cadastral").isNull(), 1).otherwise(0)).alias("null_sit"),
        F.sum(
            F.when(~F.col("cnpj_basico").rlike("^[A-Z0-9]{8}$"), 1).otherwise(0)
        ).alias("invalid_fmt"),
    ).collect()[0]

    dup_count = float(
        df.groupBy("cnpj_basico", "cnpj_ordem", "cnpj_dv")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    return pd.DataFrame(
        [
            {
                "row_count": total_rows,
                "null_cnpj_basico_rate": float(stats["null_cnpj"] or 0) / total_rows,
                "null_situacao_cadastral_rate": float(stats["null_sit"] or 0) / total_rows,
                "invalid_format_rate": float(stats["invalid_fmt"] or 0) / total_rows,
                "duplicate_establishment_count": dup_count,
            }
        ]
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Análise de qualidade e predição - A.L.I.C.E.")
    parser.add_argument("--config-path", type=str, default="src/config/metrics_process/config.py")
    parser.add_argument("--datasets", type=str, default="cnpj_estabelecimentos")
    parser.add_argument("--output-path", type=str, default="/app/data/output/execution_result")
    parser.add_argument("--contract-path", type=str, default="soda_checks/cnpj_estabelecimentos_checks.yaml")
    parser.add_argument("--source-table", type=str, default=None, help="Tabela Delta/Unity Catalog no Databricks")
    parser.add_argument("--audit-delta-table", type=str, default=None, help="Tabela Delta de destino do Quadro 6")
    parser.add_argument("--fail-on-block", action="store_true", help="Retorna Exit Code 1 se Circuit-Breaker bloquear")
    args, _ = parser.parse_known_args()

    in_databricks = is_databricks_environment()
    env_label = f"databricks-runtime-{os.environ.get('DATABRICKS_RUNTIME_VERSION')}" if in_databricks else "docker-local"

    spark = build_spark_session()
    should_stop = (not in_databricks) and (SparkSession.getActiveSession() is spark)
    try:
        if args.source_table:
            print(f"[A.L.I.C.E.] Lendo tabela do catálogo: {args.source_table}")
            target_df = spark.table(args.source_table)
            curr_df = _compute_batch_metrics(target_df)
        else:
            target_df = spark.createDataFrame(
                [
                    ("12ABC345", "0001", "99", "1", "02", "SP"),
                    ("00000191", "0001", "55", "1", "02", "DF"),
                ],
                schema=(
                    "cnpj_basico STRING, cnpj_ordem STRING, cnpj_dv STRING, "
                    "identificador_matriz_filial STRING, situacao_cadastral STRING, uf STRING"
                ),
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

        validator = FrameworkAccuracyValidator(spark=spark)
        scan_results = validator.execute_cnpj_contract_scan(
            data_source_name="spark_df",
            check_yaml_path=args.contract_path,
            spark_df=target_df,
            dataset_view_name=args.datasets,
        )

        hist_df = _build_baseline_history()
        context = QualityPredictorContext(strategy=CnpjQualityPredictor(), spark=spark)
        context.train(hist_df, dataset_name=args.datasets)
        predictions = context.predict_anomalies(curr_df, dataset_name=args.datasets)

        report = format_quadro6_report(
            scan_results=scan_results,
            dataset_name=args.datasets,
            contract_path=args.contract_path,
            ml_predictions=predictions.to_dict(orient="records"),
            environment=env_label,
        )
        print_quadro6_console(report)
        paths = save_quadro6_artifacts(report, output_dir=args.output_path)
        print(f"[A.L.I.C.E. | Evidências] JSON salvo em: {paths['json']}")
        print(f"[A.L.I.C.E. | Evidências] HTML salvo em: {paths['html']}")

        if args.audit_delta_table:
            persist_quadro6_delta(spark, report, args.audit_delta_table)

        if args.fail_on_block and report["summary"]["failed"] > 0:
            print("[A.L.I.C.E. | BLOCK] Circuit-Breaker acionado com --fail-on-block. Encerrando com código 1.")
            sys.exit(1)
    finally:
        if should_stop and not in_databricks:
            spark.stop()


if __name__ == "__main__":
    main()