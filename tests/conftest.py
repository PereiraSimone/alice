# tests/conftest.py
from datetime import datetime, timezone
import html
import json
import os
from typing import Any, Dict, List, Tuple
import pytest


_TEST_RESULTS: List[Dict[str, Any]] = []


def _classify_test(test_name: str) -> Tuple[str, str, str]:
    """
    Mapeia cada teste automatizado para:
    (camada_piramide, secao_monografia, polaridade)
    conforme Seção 2.4 (Pirâmide de Testes) e Capítulos 3–4 da Monografia A.L.I.C.E.
    """
    name = test_name.lower()

    if "negativo" in name or "insucesso" in name:
        polaridade = "Negativo (Circuit-Breaker / Fail-Fast)"
    else:
        polaridade = "Positivo (Happy Path)"

    if "test_01" in name:
        return (
            "Base (Unitário / Sintaxe & Estrutura)",
            "Seção 3.2.1 (Frente 1 — CI/CD Quality Gate)",
            polaridade,
        )
    if "test_02" in name:
        return (
            "Base (Unitário / Configuration-as-Code)",
            "Seção 2.5 (CaC: Reprodutibilidade & Versionamento)",
            polaridade,
        )
    if "test_03" in name:
        return (
            "Intermediário (Contrato em Runtime)",
            "Seção 3.3 (PoC — Baseline Numérico RFB)",
            polaridade,
        )
    if "test_04" in name:
        return (
            "Intermediário (Contrato em Runtime)",
            "Seção 3.3 / IN RFB nº 2.229/2024 (CNPJ Alfanumérico)",
            polaridade,
        )
    if "test_05" in name:
        return (
            "Intermediário (Schema Enforcement)",
            "Seção 4.0 (Experimento de Regressão — Tipagem BIGINT vs STRING)",
            polaridade,
        )
    if "test_06" in name:
        return (
            "Intermediário (Completude & Circuit-Breaker)",
            "Seção 4.1 / Quadro 6 (Reprodução PR #3 — cnpj_basico nulo)",
            polaridade,
        )
    if "test_07" in name:
        return (
            "Intermediário (Dimensões de Qualidade)",
            "Seção 2.3 (Unicidade, Validade, Razoabilidade)",
            polaridade,
        )
    if "test_08" in name:
        return (
            "Intermediário (Consistência Cross-Field)",
            "Seção 2.3 (Consistência & Integridade Referencial)",
            polaridade,
        )
    if "test_09" in name:
        return (
            "Intermediário (Produtos Gold & LGPD)",
            "Seção 3.4.2 Quadro 4 & 3.4.3 Quadro 5 (360, QSA LGPD, Score PJ)",
            polaridade,
        )
    if "test_10" in name:
        return (
            "Topo (Observabilidade & Calibração ML)",
            "Seção 3.2.2 (Frente 2 — RandomForest sobre logs Soda Core)",
            polaridade,
        )
    if "test_11" in name:
        return (
            "Topo (Monitoramento Contínuo & ML)",
            "Seção 3.2.2 / 4.2 (IsolationForest — Detecção de Anomalias)",
            polaridade,
        )
    if "test_sucesso_contrato" in name or "test_insucesso_contrato" in name:
        return (
            "Intermediário + Topo (Integração E2E)",
            "Seção 3.2 & 4.2 (Soda Core + CnpjQualityPredictor)",
            polaridade,
        )

    return ("Geral", "Monografia A.L.I.C.E.", polaridade)


def _resolve_output_dir() -> str:
    """Usa /app/data/output no container Docker ou ./data_output localmente."""
    docker_dir = "/app/data/output"
    if os.path.isdir("/app/data") or os.environ.get("ALICE_DOCKER") == "1":
        try:
            os.makedirs(docker_dir, exist_ok=True)
            return docker_dir
        except OSError:
            pass
    local_dir = os.path.join(os.getcwd(), "data_output")
    os.makedirs(local_dir, exist_ok=True)
    return local_dir


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item: pytest.Item, call: pytest.CallInfo[Any]):
    outcome = yield
    report = outcome.get_result()
    if report.when == "call":
        func = getattr(item, "obj", None)
        doc = (getattr(func, "__doc__", None) or "").strip().replace("\n", " ")
        doc = " ".join(doc.split())
        camada, secao, polaridade = _classify_test(item.name)
        _TEST_RESULTS.append(
            {
                "nodeid": item.nodeid,
                "name": item.name,
                "outcome": report.outcome.upper(),
                "duration_s": round(float(report.duration), 3),
                "camada_piramide": camada,
                "referencia_monografia": secao,
                "polaridade": polaridade,
                "descricao": doc,
            }
        )


def pytest_sessionfinish(session: pytest.Session, exitstatus: int) -> None:
    if not _TEST_RESULTS:
        return

    output_dir = _resolve_output_dir()
    html_path = os.path.join(output_dir, "relatorio_evidencias_banca.html")
    json_path = os.path.join(output_dir, "relatorio_evidencias_banca.json")

    total = len(_TEST_RESULTS)
    passed = sum(1 for r in _TEST_RESULTS if r["outcome"] == "PASSED")
    failed = sum(1 for r in _TEST_RESULTS if r["outcome"] == "FAILED")
    skipped = sum(1 for r in _TEST_RESULTS if r["outcome"] == "SKIPPED")
    positivos = sum(1 for r in _TEST_RESULTS if "Positivo" in r["polaridade"])
    negativos = sum(1 for r in _TEST_RESULTS if "Negativo" in r["polaridade"])
    pass_rate = (passed / total * 100.0) if total else 0.0
    total_duration = round(sum(r["duration_s"] for r in _TEST_RESULTS), 2)

    camadas_summary: Dict[str, Dict[str, int]] = {}
    for r in _TEST_RESULTS:
        c = r["camada_piramide"]
        if c not in camadas_summary:
            camadas_summary[c] = {"total": 0, "passed": 0, "failed": 0}
        camadas_summary[c]["total"] += 1
        if r["outcome"] == "PASSED":
            camadas_summary[c]["passed"] += 1
        elif r["outcome"] == "FAILED":
            camadas_summary[c]["failed"] += 1

    payload = {
        "titulo": "Relatório Automático de Evidências para Banca — Framework A.L.I.C.E.",
        "monografia": "Garantia de Qualidade e DataOps: Proposta de um Framework Adaptativo para Pipelines de Dados (Simone Pereira Pinto, USP/PECE 2026)",
        "timestamp_utc": datetime.now(timezone.utc).isoformat(),
        "exitstatus": exitstatus,
        "resumo": {
            "total": total,
            "passed": passed,
            "failed": failed,
            "skipped": skipped,
            "positivos": positivos,
            "negativos": negativos,
            "taxa_sucesso_pct": round(pass_rate, 2),
            "duracao_total_s": total_duration,
        },
        "por_camada_piramide": camadas_summary,
        "testes": _TEST_RESULTS,
    }

    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)

    camada_cards = "\n".join(
        f"<div class='kpi'>"
        f"<div class='kpi-label'>{html.escape(cam)}</div>"
        f"<div class='kpi-val'>{stats['passed']}/{stats['total']} PASS</div>"
        f"</div>"
        for cam, stats in camadas_summary.items()
    )

    rows_html = "\n".join(
        f"<tr>"
        f"<td><code>{html.escape(r['name'])}</code></td>"
        f"<td>{html.escape(r['polaridade'])}</td>"
        f"<td>{html.escape(r['camada_piramide'])}</td>"
        f"<td>{html.escape(r['referencia_monografia'])}</td>"
        f"<td>{html.escape(r['descricao'])}</td>"
        f"<td>{r['duration_s']:.3f}s</td>"
        f"<td style='font-weight:700;color:{'#15803d' if r['outcome'] == 'PASSED' else '#b91c1c'}'>{html.escape(r['outcome'])}</td>"
        f"</tr>"
        for r in _TEST_RESULTS
    )

    status_bg = "#15803d" if failed == 0 else "#b91c1c"
    html_doc = f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
  <meta charset="UTF-8" />
  <title>A.L.I.C.E. — Relatório de Evidências da Banca</title>
  <style>
    body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 32px; background: #f8fafc; color: #0f172a; }}
    .header {{ background: #0f172a; color: #f8fafc; padding: 24px; border-radius: 12px; margin-bottom: 24px; }}
    .header h1 {{ margin: 0 0 8px 0; font-size: 22px; }}
    .header p {{ margin: 4px 0; color: #cbd5e1; font-size: 13px; }}
    .badge {{ display: inline-block; padding: 4px 12px; border-radius: 999px; background: {status_bg}; color: #fff; font-weight: 700; font-size: 12px; }}
    .grid {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 14px; margin-bottom: 24px; }}
    .kpi {{ background: #ffffff; border: 1px solid #e2e8f0; border-radius: 10px; padding: 14px 16px; box-shadow: 0 1px 2px rgba(0,0,0,0.04); }}
    .kpi-label {{ font-size: 12px; color: #475569; margin-bottom: 6px; font-weight: 600; }}
    .kpi-val {{ font-size: 20px; font-weight: 700; color: #0f172a; }}
    .card {{ background: #ffffff; border: 1px solid #e2e8f0; border-radius: 10px; padding: 20px; margin-bottom: 24px; overflow-x: auto; }}
    h2 {{ margin-top: 0; font-size: 16px; color: #1e293b; }}
    table {{ width: 100%; border-collapse: collapse; font-size: 12.5px; }}
    th, td {{ border-bottom: 1px solid #e2e8f0; padding: 8px 10px; text-align: left; vertical-align: top; }}
    th {{ background: #f1f5f9; color: #334155; font-weight: 600; }}
    code {{ background: #f1f5f9; padding: 2px 5px; border-radius: 4px; font-size: 11.5px; }}
  </style>
</head>
<body>
  <div class="header">
    <h1>Framework A.L.I.C.E. — Relatório Automático de Evidências (Banca USP/PECE)</h1>
    <p>{html.escape(payload['monografia'])}</p>
    <p>Execução UTC: {html.escape(payload['timestamp_utc'])} &nbsp;|&nbsp; Duração Total: {total_duration:.2f}s &nbsp;|&nbsp; <span class="badge">{passed}/{total} APROVADOS ({pass_rate:.1f}%)</span></p>
  </div>

  <div class="grid">
    <div class="kpi"><div class="kpi-label">Total de Cenários</div><div class="kpi-val">{total} ({positivos} Positivos / {negativos} Negativos)</div></div>
    <div class="kpi"><div class="kpi-label">Taxa de Sucesso</div><div class="kpi-val">{pass_rate:.1f}%</div></div>
    <div class="kpi"><div class="kpi-label">Duração da Suíte</div><div class="kpi-val">{total_duration:.2f}s</div></div>
  </div>

  <div class="card">
    <h2>Cobertura por Camada da Pirâmide de Testes (Seção 2.4)</h2>
    <div class="grid" style="margin-bottom:0;">
      {camada_cards}
    </div>
  </div>

  <div class="card">
    <h2>Matriz Detalhada de Evidências Executadas</h2>
    <table>
      <thead>
        <tr>
          <th>Teste</th>
          <th>Polaridade</th>
          <th>Camada da Pirâmide</th>
          <th>Referência na Monografia</th>
          <th>Cenário Validado</th>
          <th>Tempo</th>
          <th>Status</th>
        </tr>
      </thead>
      <tbody>
        {rows_html}
      </tbody>
    </table>
  </div>
</body>
</html>
"""
    with open(html_path, "w", encoding="utf-8") as f:
        f.write(html_doc)

    print(f"\n[A.L.I.C.E. | Banca] Relatório HTML de evidências gerado em: {html_path}")
    print(f"[A.L.I.C.E. | Banca] Relatório JSON de evidências gerado em: {json_path}")
