"""
Read the OSINT agent results from the target table and write a readable Markdown report.

Target table: DM_NM.NOTA_MONITORIZARE_PJ_DAILY_OSINT_AGENT
Columns read: ARCDATE (source ARCDATE), CONTRAGENTID (source ID), IDNO, RUNTIME, AML_REPORT (NCLOB, JSON text)
Rows are sorted by ARCDATE (then RUNTIME, CONTRAGENTID). Read only: nothing is written to the DB.

Credentials: the same env variables as the pipeline (read from osint_agent/.env if present; under
Airflow / on the server the real env variables are used, they win over .env):
    ORACLE_SQL_USERNAME, ORACLE_SQL_PASSWORD, ORACLE_SQL_CONNECTION_STRING (host:port), ORACLE_SQL_SERVICE_NAME

Run (from the osint_agent folder):
    python agent_components/report_from_target.py
    python agent_components/report_from_target.py --from 2026-11-10 --to 2026-11-19
    python agent_components/report_from_target.py --idno 1021600048015 --out my_report.md
    python agent_components/report_from_target.py --contragentid 101
    python agent_components/report_from_target.py --sqlite test.db --table OSINT   # local test, no Oracle

Standalone tool: not imported by the pipeline (step_2_osint_agent_aml_summary.py), no effect on the DAG.

--from / --to filter on ARCDATE (date only, both days included).
Default output: osint_agent/target_reports/osint_report_<YYYYMMDD_HHMMSS>.md (folder created if missing)
Needs: pip install sqlalchemy oracledb python-dotenv
"""
import argparse
import json
import os
from datetime import datetime, timedelta
from pathlib import Path

from sqlalchemy import URL, create_engine, text

HERE = Path(__file__).resolve().parent
PROJECT_DIR = HERE.parent                                     # osint_agent/ (same as Config.PROJECT_DIR)
REPORTS_DIR = PROJECT_DIR / "target_reports"
TARGET_TABLE = "DM_NM.NOTA_MONITORIZARE_PJ_DAILY_OSINT_AGENT"   # = Config.TARGET_TABLE

# FinalReport fields in Section IV order, with the labels shown in the report
REPORT_FIELDS = [
    ("rezumat_analiza",             "Rezumat analiză"),
    ("scor_risc",                   "Scor risc"),
    ("analiza_suspiciuni",          "Analiza suspiciunilor"),
    ("situatie_actuala",            "Situația actuală"),
    ("traiectorie",                 "Traiectorie"),
    ("recomandare_relatie_afaceri", "Recomandare relație de afaceri"),
    ("concluzie_finala",            "Concluzie finală"),
]


# ──────────────────────────────────────────────────────────────
# DB
# ──────────────────────────────────────────────────────────────
def make_oracle_engine():
    try:
        from dotenv import load_dotenv
        load_dotenv(PROJECT_DIR / ".env", override=False)   # real env variables win over .env
    except ImportError:
        pass
    names = ["ORACLE_SQL_USERNAME", "ORACLE_SQL_PASSWORD",
             "ORACLE_SQL_CONNECTION_STRING", "ORACLE_SQL_SERVICE_NAME"]
    vals = {n: os.getenv(n) for n in names}
    missing = [n for n, v in vals.items() if not v]
    if missing:
        raise SystemExit(f"Missing env variables: {missing}")

    import oracledb
    oracledb.defaults.fetch_lobs = False     # NCLOB/CLOB come back as plain Python str, not LOB objects

    host, _, port = vals["ORACLE_SQL_CONNECTION_STRING"].partition(":")
    url = URL.create("oracle+oracledb",
                     username=vals["ORACLE_SQL_USERNAME"], password=vals["ORACLE_SQL_PASSWORD"],
                     host=host, port=int(port) if port else None,
                     query={"service_name": vals["ORACLE_SQL_SERVICE_NAME"]})
    return create_engine(url, pool_size=1, max_overflow=0)


def fetch_rows(engine, table, date_from=None, date_to=None, contragentid=None, idno=None):
    where, params = [], {}
    if date_from:
        where.append("ARCDATE >= :d_from")
        params["d_from"] = datetime.combine(date_from, datetime.min.time())
    if date_to:                                   # whole last day included
        where.append("ARCDATE < :d_to")
        params["d_to"] = datetime.combine(date_to + timedelta(days=1), datetime.min.time())
    if contragentid:
        where.append("CONTRAGENTID = :cid")
        params["cid"] = int(contragentid)
    if idno:
        where.append("TRIM(IDNO) = :idno")
        params["idno"] = str(idno).strip()
    sql = f"""
        SELECT ARCDATE, CONTRAGENTID, IDNO, RUNTIME, AML_REPORT
          FROM {table}
        {"WHERE " + " AND ".join(where) if where else ""}
         ORDER BY CASE WHEN ARCDATE IS NULL THEN 1 ELSE 0 END,   -- NULLs last (same in Oracle and SQLite)
                  ARCDATE, RUNTIME, CONTRAGENTID
    """
    with engine.connect() as conn:
        rows = [dict(r._mapping) for r in conn.execute(text(sql), params)]
    # column names come back lower-case from Oracle, upper-case from SQLite -> normalise
    rows = [{k.lower(): v for k, v in r.items()} for r in rows]
    for r in rows:                                # safety: LOB object if fetch_lobs could not be applied
        if r["aml_report"] is not None and hasattr(r["aml_report"], "read"):
            r["aml_report"] = r["aml_report"].read()
    return rows


# ──────────────────────────────────────────────────────────────
# Markdown
# ──────────────────────────────────────────────────────────────
def fmt_dt(v, with_time=True):
    if v is None:
        return "—"
    if isinstance(v, str):
        return v
    return v.strftime("%Y-%m-%d %H:%M:%S" if with_time else "%Y-%m-%d")


def risk_band(score):
    if not isinstance(score, (int, float)):
        return "—"
    # bands of methodology AM-2026-10-09-v3 (since 2026-11-19); rows scored before used 0-25/26-50/51-75/76-100
    if score <= 24:
        return "SCĂZUT"
    if score <= 44:
        return "MODERAT"
    if score <= 64:
        return "SEMNIFICATIV"
    if score <= 84:
        return "RIDICAT"
    return "CRITIC"


def parse_report(raw):
    """-> (dict or None, status). status: OK / FAILED (NULL) / INVALID JSON"""
    if raw is None:
        return None, "FAILED (AML_REPORT is NULL)"
    try:
        data = json.loads(raw)
    except (ValueError, TypeError):
        return None, "INVALID JSON"
    if not isinstance(data, dict):
        return None, "INVALID JSON"
    return data, "OK"


def cell(s, limit=80):
    s = " ".join(str(s).split()).replace("|", "\\|")
    return s if len(s) <= limit else s[: limit - 1] + "…"


def build_markdown(rows, filters_text):
    parsed = [(r, *parse_report(r["aml_report"])) for r in rows]
    n_ok = sum(1 for _, _, st in parsed if st == "OK")

    out = [
        "# OSINT agent — rezultate din tabelul țintă",
        "",
        f"- Generat: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}",
        f"- Tabel: `{TARGET_TABLE}`",
        f"- Filtre: {filters_text}",
        f"- Rânduri: **{len(rows)}** (cu raport: {n_ok}, fără raport/eronate: {len(rows) - n_ok})",
        "- Sortare: ARCDATE, RUNTIME, CONTRAGENTID",
        "",
        "## Sumar",
        "",
        "| # | ARCDATE | CONTRAGENTID | IDNO | RUNTIME | Scor | Nivel | Recomandare |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for i, (r, rep, st) in enumerate(parsed, 1):
        score = rep.get("scor_risc") if rep else None
        rec = cell(rep.get("recomandare_relatie_afaceri", ""), 70) if rep else st
        out.append(f"| {i} | {fmt_dt(r['arcdate'])} | {r['contragentid']} | {r['idno'] if r['idno'] is not None else '—'} "
                   f"| {fmt_dt(r['runtime'])} | {score if score is not None else '—'} "
                   f"| {risk_band(score)} | {rec} |")

    out += ["", "---", "", "## Rapoarte", ""]
    for i, (r, rep, st) in enumerate(parsed, 1):
        out += [
            f"### {i}. CONTRAGENTID {r['contragentid']} — ARCDATE {fmt_dt(r['arcdate'])}",
            "",
            f"| IDNO | RUNTIME | Status |",
            f"|---|---|---|",
            f"| {r['idno'] if r['idno'] is not None else '—'} | {fmt_dt(r['runtime'])} | {st} |",
            "",
        ]
        if rep is None:
            if st == "INVALID JSON":
                out += ["Conținut brut AML_REPORT:", "", "```", str(r["aml_report"]), "```", ""]
            out += ["---", ""]
            continue
        for key, label in REPORT_FIELDS:
            val = rep.get(key)
            if key == "scor_risc":
                out += [f"**{label}:** {val if val is not None else '—'} ({risk_band(val)})", ""]
            else:
                out += [f"**{label}**", "", str(val).strip() if val not in (None, "") else "—", ""]
        links = rep.get("rezultate_cautare") or []
        out += [f"**Rezultate căutare** ({len(links)})", ""]
        out += [f"- {x}" for x in links] or ["—"]
        extra = [k for k in rep if k not in {f for f, _ in REPORT_FIELDS} | {"rezultate_cautare"}]
        if extra:                                     # fields we don't know yet are shown, never dropped
            out += ["", "**Alte câmpuri**", ""]
            out += [f"- `{k}`: {cell(rep[k], 300)}" for k in extra]
        out += ["", "---", ""]
    return "\n".join(out)


# ──────────────────────────────────────────────────────────────
def main():
    ap = argparse.ArgumentParser(description="Markdown report from the OSINT target table")
    ap.add_argument("--from", dest="date_from", help="ARCDATE from, YYYY-MM-DD (included)")
    ap.add_argument("--to", dest="date_to", help="ARCDATE to, YYYY-MM-DD (included)")
    ap.add_argument("--contragentid", help="only this CONTRAGENTID (source ID)")
    ap.add_argument("--idno", help="only this IDNO")
    ap.add_argument("--table", default=TARGET_TABLE)
    ap.add_argument("--out", help="output .md path")
    ap.add_argument("--sqlite", help="read from a SQLite file instead of Oracle (local test)")
    a = ap.parse_args()

    d_from = datetime.strptime(a.date_from, "%Y-%m-%d").date() if a.date_from else None
    d_to = datetime.strptime(a.date_to, "%Y-%m-%d").date() if a.date_to else None

    engine = create_engine(f"sqlite:///{a.sqlite}") if a.sqlite else make_oracle_engine()
    try:
        rows = fetch_rows(engine, a.table, d_from, d_to, a.contragentid, a.idno)
    finally:
        engine.dispose()

    filters = []
    if d_from: filters.append(f"ARCDATE ≥ {d_from}")
    if d_to: filters.append(f"ARCDATE ≤ {d_to}")
    if a.contragentid: filters.append(f"CONTRAGENTID = {a.contragentid}")
    if a.idno: filters.append(f"IDNO = {a.idno}")
    md = build_markdown(rows, ", ".join(filters) or "niciunul (toate rândurile)")

    if a.out:
        out = Path(a.out)
    else:
        REPORTS_DIR.mkdir(exist_ok=True)
        out = REPORTS_DIR / f"osint_report_{datetime.now():%Y%m%d_%H%M%S}.md"
    out.write_text(md, encoding="utf-8")
    print(f"{len(rows)} rows -> {out}")


if __name__ == "__main__":
    main()
