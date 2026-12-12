"""BatnaShop 360 - G9 Airflow: functions of the 4 tasks."""
import hashlib, json, shutil, sqlite3
from contextlib import closing
from datetime import datetime
from pathlib import Path
import pandas as pd

BASE = Path.home() / "batnashop_data"
SOURCE = BASE / "source"
RAW = BASE / "staging" / "raw"
VALID = BASE / "output" / "valid"
EXC = BASE / "output" / "exceptions"
REPORTS = BASE / "reports"
REF = BASE / "reference"
DB = BASE / "output" / "batnashop_staging.db"
FILES = ["Customers.csv", "Products.csv", "Sales.csv"]


def read(path):
    return pd.read_csv(path, dtype=str, encoding="utf-8-sig", keep_default_na=False)


def sha256(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


# ---------- Task 1: ingest_csv ----------
def ingest_csv():
    RAW.mkdir(parents=True, exist_ok=True)
    REPORTS.mkdir(parents=True, exist_ok=True)
    rows = []
    for name in FILES:
        src = SOURCE / name
        if not src.exists():
            raise FileNotFoundError(f"Source file missing: {src}")
        dst = RAW / name
        shutil.copy2(src, dst)
        h_src, h_dst = sha256(src), sha256(dst)
        if h_src != h_dst:
            raise ValueError(f"Corrupted copy: {name}")
        n = len(read(dst))
        rows.append({"file": name, "time": now(), "status": "OK", "rows": n, "sha256": h_dst[:16]})
        print(f"[ingest] {name}: {n} rows copied, SHA256 identical")
    pd.DataFrame(rows).to_csv(REPORTS / "ingestion_log.csv", index=False)
    print(f"[ingest] log written: {REPORTS / 'ingestion_log.csv'}")


# ---------- Task 2: validate_data ----------
def validate_data(strict=False):
    for d in (VALID, EXC, REPORTS):
        d.mkdir(parents=True, exist_ok=True)
    c, p, s = (read(RAW / f) for f in FILES)
    exc, report = [], []

    def flag(df, source, reason, key):
        if df.empty:
            return
        exc.append(pd.DataFrame({
            "source_file": source,
            "reason": reason,
            "record_key": df[key].values,
            "raw_row": [json.dumps(r, ensure_ascii=False) for r in df.to_dict("records")],
        }))

    dup_c = c.duplicated("customer_id", keep="first")
    flag(c[dup_c], "Customers.csv", "duplicate_customer_id", "customer_id")
    vc = c[~dup_c]
    dup_p = p.duplicated("product_id", keep="first")
    flag(p[dup_p], "Products.csv", "duplicate_product_id", "product_id")
    vp = p[~dup_p]

    dup_s = s.duplicated("sale_id", keep="first")
    flag(s[dup_s], "Sales.csv", "duplicate_sale_id", "sale_id")
    s1 = s[~dup_s].copy()
    q = pd.to_numeric(s1.quantity, errors="coerce")
    a = pd.to_numeric(s1.amount, errors="coerce")
    d = pd.to_datetime(s1["date"], format="%Y-%m-%d", errors="coerce")
    price = pd.to_numeric(vp.set_index("product_id")["price"], errors="coerce")
    expected = q * s1.product_id.map(price)

    reason = pd.Series("", index=s1.index)
    rules = [
        ("missing_sale_id", s1.sale_id == ""),
        ("missing_quantity", s1.quantity == ""),
        ("missing_amount", s1.amount == ""),
        ("invalid_quantity", q.isna() | (q <= 0)),
        ("invalid_amount", a.isna()),
        ("invalid_date", d.isna()),
        ("unknown_customer_id", ~s1.customer_id.isin(vc.customer_id)),
        ("unknown_product_id", ~s1.product_id.isin(vp.product_id)),
        ("amount_not_qty_x_price", (a - expected).abs() > 0.01),
    ]
    for label, mask in rules:
        reason[mask & (reason == "")] = label
    bad = reason != ""
    flag(s1[bad], "Sales.csv", reason[bad].values, "sale_id")
    vs = s1[~bad]

    vc.to_csv(VALID / "Customers.csv", index=False, encoding="utf-8")
    vp.to_csv(VALID / "Products.csv", index=False, encoding="utf-8")
    vs.to_csv(VALID / "Sales.csv", index=False, encoding="utf-8")
    cols = ["source_file", "reason", "record_key", "raw_row"]
    exc_df = pd.concat(exc, ignore_index=True) if exc else pd.DataFrame(columns=cols)
    exc_df.to_csv(EXC / "exceptions.csv", index=False, encoding="utf-8")

    for name, raw, ok in [("Customers.csv", c, vc), ("Products.csv", p, vp), ("Sales.csv", s, vs)]:
        report.append({"check": "rows_in", "file": name, "count": len(raw), "severity": "info"})
        report.append({"check": "rows_valid", "file": name, "count": len(ok), "severity": "info"})
        report.append({"check": "rows_exception", "file": name, "count": len(raw) - len(ok), "severity": "info"})
    if len(exc_df):
        for (fname, why), n in exc_df.groupby(["source_file", "reason"]).size().items():
            report.append({"check": why, "file": fname, "count": int(n), "severity": "error"})
    # NOTE: "Algérie" is a spelling found in the raw DATA, so it must stay as is
    ALIASES = {"ALG", "Algérie", "algeria"}
    warns = [
        ("empty_city", "Customers.csv", (vc.city == "").sum()),
        ("empty_segment", "Customers.csv", (vc.segment == "").sum()),
        ("country_alias_of_algeria", "Customers.csv", vc.country.isin(ALIASES).sum()),
        ("category_case_inconsistent", "Products.csv", (vp.category != vp.category.str.capitalize()).sum()),
        ("product_name_whitespace", "Products.csv", (vp.product_name != vp.product_name.str.strip()).sum()),
    ]
    for label, fname, n in warns:
        report.append({"check": label, "file": fname, "count": int(n), "severity": "warning"})

    # Summary totals (appended at the bottom of the report)
    n_err = sum(r["count"] for r in report if r["severity"] == "error")
    n_warn = sum(r["count"] for r in report if r["severity"] == "warning")
    report.append({"check": "TOTAL_ERRORS", "file": "ALL", "count": n_err, "severity": "summary"})
    report.append({"check": "TOTAL_WARNINGS", "file": "ALL", "count": n_warn, "severity": "summary"})

    rep = pd.DataFrame(report)
    rep.to_csv(REPORTS / "quality_report.csv", index=False, encoding="utf-8")
    print(rep.to_string(index=False))

    if strict and len(exc_df) > 0:
        raise ValueError(f"STRICT validation failed: {len(exc_df)} records in exception")
    print(f"[validate] done: {len(exc_df)} exceptions isolated | {n_err} errors, {n_warn} warnings")


# ---------- Task 3: load_staging ----------
def load_staging():
    """Loads the VALID data into SQLite (stg_* tables). Idempotent: replace."""
    DB.parent.mkdir(parents=True, exist_ok=True)
    c, p, s = (read(VALID / f) for f in FILES)
    p["price"] = pd.to_numeric(p["price"])
    s["quantity"] = pd.to_numeric(s["quantity"]).astype(int)
    s["amount"] = pd.to_numeric(s["amount"])
    with closing(sqlite3.connect(DB)) as con:
        c.to_sql("stg_customers", con, if_exists="replace", index=False)
        p.to_sql("stg_products", con, if_exists="replace", index=False)
        s.to_sql("stg_sales", con, if_exists="replace", index=False)
        con.commit()
        for t in ("stg_customers", "stg_products", "stg_sales"):
            n = con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0]
            print(f"[load] {t}: {n} rows loaded into {DB.name}")


# ---------- Task 4: check_kpis ----------
def check_kpis():
    checks = []

    def add(name, expected, actual, tol=0.0):
        ok = abs(float(expected) - float(actual)) <= tol
        checks.append({"check": name, "expected": expected, "actual": actual,
                       "status": "PASS" if ok else "FAIL"})

    # 1) Reconciliation: raw = valid + exceptions (no silent loss)
    exc = read(EXC / "exceptions.csv")
    for f in FILES:
        n_raw = len(read(RAW / f))
        n_valid = len(read(VALID / f))
        n_exc = int((exc.source_file == f).sum())
        add(f"reconcile_{f}: raw = valid + exceptions", n_raw, n_valid + n_exc)

    with closing(sqlite3.connect(DB)) as con:
        q = lambda sql: con.execute(sql).fetchone()[0]

        # 2) Database = valid files
        for f, t in zip(FILES, ["stg_customers", "stg_products", "stg_sales"]):
            add(f"db_rows_{t} = valid csv", len(read(VALID / f)), q(f"SELECT COUNT(*) FROM {t}"))

        # 3) sale_id uniqueness and referential integrity
        add("sale_id unique", q("SELECT COUNT(*) FROM stg_sales"),
            q("SELECT COUNT(DISTINCT sale_id) FROM stg_sales"))
        add("orphan customer_id = 0", 0, q(
            "SELECT COUNT(*) FROM stg_sales s LEFT JOIN stg_customers c "
            "ON s.customer_id = c.customer_id WHERE c.customer_id IS NULL"))
        add("orphan product_id = 0", 0, q(
            "SELECT COUNT(*) FROM stg_sales s LEFT JOIN stg_products p "
            "ON s.product_id = p.product_id WHERE p.product_id IS NULL"))

        # 4) Common KPIs (contract definitions)
        revenue = q("SELECT COALESCE(SUM(amount),0) FROM stg_sales")
        units = q("SELECT COALESCE(SUM(quantity),0) FROM stg_sales")
        trans = q("SELECT COUNT(DISTINCT sale_id) FROM stg_sales")
        active = q("SELECT COUNT(DISTINCT customer_id) FROM stg_sales")
        repeat_n = q("SELECT COUNT(*) FROM (SELECT customer_id FROM stg_sales "
                     "GROUP BY customer_id HAVING COUNT(DISTINCT sale_id) >= 2)")
    kpis = {
        "revenue_dzd": revenue,
        "units_sold": units,
        "transactions": trans,
        "avg_unit_price": round(revenue / units, 2) if units else None,
        "avg_transaction_value": round(revenue / trans, 2) if trans else None,
        "active_customers": active,
        "repeat_customer_rate": round(repeat_n / active, 4) if active else None,
    }

    # 5) Comparison with the instructor's reference values (if provided)
    ref_file = REF / "expected_kpis.csv"   # columns: metric,expected
    if ref_file.exists():
        for _, r in read(ref_file).iterrows():
            if r["metric"] in kpis:
                add(f"reference_{r['metric']}", float(r["expected"]), kpis[r["metric"]], tol=0.01)
    else:
        print(f"[kpis] WARNING: no reference file ({ref_file.name}), comparison skipped")

    REPORTS.mkdir(parents=True, exist_ok=True)
    pd.DataFrame([{"kpi": k, "value": v} for k, v in kpis.items()]).to_csv(
        REPORTS / "kpi_report.csv", index=False)
    rep = pd.DataFrame(checks)
    rep.to_csv(REPORTS / "kpi_checks.csv", index=False)
    print(rep.to_string(index=False))
    print("\n[kpis] KPIs:", kpis)

    failed = rep[rep.status == "FAIL"]
    if len(failed):
        raise AssertionError(f"{len(failed)} KPI check(s) failed: {failed.check.tolist()}")
    print("[kpis] all checks PASS")