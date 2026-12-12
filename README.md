# BatnaShop 360 – G09 Apache Airflow: How to Run

Four-task Airflow DAG `batnashop_etl`:
`ingest_csv → validate_data → load_staging → check_kpis`

**Team:** Mourad Mostafa Saber, Moumen Mesbah, Abdellah Douak, Zidani Abd El Hamid
**Group 1, AI 4th year, University of Batna 2**
**Tested with:** Ubuntu on WSL 2 (Windows 10), Python 3.12.16, Apache Airflow 3.2.1

> **Trigger mode: MANUAL.** The DAG has `schedule=None`, so it never starts by itself. You start every run yourself from the Airflow web UI (step 6). Automatic scheduling is a planned future enhancement.

---

## 0. Repository layout (what you received)

```
BatnaShop360_G09_Airflow/
├── project/
│   ├── tasks.py            # the 4 task functions (data work)
│   ├── batnashop_etl.py    # the DAG (order, retries, parameters)
│   └── profile.py          # optional: one-time data profiling script
├── data/source/            # Customers.csv, Products.csv, Sales.csv
└── README.md
```

Run all commands below from the repository root unless stated otherwise.

---

## 1. Prerequisites

- Ubuntu (native, or WSL 2 on Windows)
- Internet access for the installation only
- About 2 GB of free disk space

Install base packages:

```bash
sudo apt update && sudo apt install -y python3-pip python3-venv curl
```

---

## 2. Create the Python 3.12 virtual environment

Ubuntu's default Python may be too new for Airflow (we had 3.14, which failed), so we create the venv with Python 3.12 using `uv`.

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
source ~/.bashrc

mkdir -p ~/batnashop && cd ~/batnashop
uv venv --python 3.12 venv
source venv/bin/activate
python --version        # must print Python 3.12.x
```

---

## 3. Install Airflow 3.2.1 and pandas

```bash
echo 'export AIRFLOW_HOME=~/airflow' >> ~/.bashrc
export AIRFLOW_HOME=~/airflow

AIRFLOW_VERSION=3.2.1
PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

uv pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
uv pip install pandas

airflow version         # must print 3.2.1
```

> In Airflow 3 the command is `airflow version` (not `airflow --version`).

---

## 4. Copy the project files into place

Go back to the repository folder, then:

```bash
# DAG + tasks (Airflow reads them from its dags folder)
mkdir -p ~/airflow/dags/batnashop
cp project/tasks.py project/batnashop_etl.py ~/airflow/dags/batnashop/

# Data folders used by tasks.py  (BASE = ~/batnashop_data)
mkdir -p ~/batnashop_data/{source,staging/raw,output/valid,output/exceptions,reports,reference}

# The three source CSVs (never modified by the pipeline)
cp data/source/Customers.csv data/source/Products.csv data/source/Sales.csv ~/batnashop_data/source/

# Optional profiling script
cp project/profile.py ~/batnashop_data/
```

Check:

```bash
ls ~/batnashop_data/source      # Customers.csv  Products.csv  Sales.csv
```

> Do **not** edit the file names or column names of the CSVs. The code expects exactly: `Customers.csv`, `Products.csv`, `Sales.csv`.

---

## 5. Start Airflow

Open a terminal, activate the venv and keep it open:

```bash
cd ~/batnashop && source venv/bin/activate
export AIRFLOW_HOME=~/airflow
airflow standalone
```

Wait about 1–2 minutes. Long scrolling logs are normal (Airflow parses its bundled example DAGs).

In a **second terminal**, check that the DAG is registered with no error:

```bash
cd ~/batnashop && source venv/bin/activate
export AIRFLOW_HOME=~/airflow
airflow dags list-import-errors      # should report no errors
airflow dags list | grep batnashop_etl
```

---

## 6. Trigger the DAG manually (this is the only way it starts)

1. Open **http://localhost:8080** in your browser (on WSL 2 this works from Windows).
2. Log in as **`admin`**. The password is in:
   ```bash
   cat ~/airflow/simple_auth_manager_passwords.json.generated
   ```
3. In the DAG list, search `batnashop_etl` (or filter by tag `G9`).
4. Click the DAG, then **Trigger**.
5. Leave `strict` = **false** for a normal run and confirm.
6. Open the **Graph** or **Grid** view: the four tasks should turn green. Click a task, then **Logs**, to read its output.

Expected result: **Success**, all 4 tasks green, run time of a few seconds.

---

## 7. Verify the results

```bash
cd ~/batnashop_data
ls reports output/valid output/exceptions
cat reports/kpi_report.csv
cat reports/kpi_checks.csv        # every line should say PASS
```

With the original dataset (152 / 40 / 1,803 rows) you should get:

| Item | Expected value |
|---|---|
| Valid rows (Customers / Products / Sales) | 150 / 40 / 1,790 |
| Rejected rows (exceptions) | 15 (2 customers + 13 sales) |
| Revenue | 61,179,800 DZD |
| Units sold / Transactions | 2,837 / 1,790 |
| Active customers | 150 |
| Integrity checks | 9 / 9 PASS |

If you use a different dataset, the numbers will differ. The checks must still all PASS.

Optional database check:

```bash
python - <<'EOF'
import sqlite3, os
con = sqlite3.connect(os.path.expanduser("~/batnashop_data/output/batnashop_staging.db"))
for t in ("stg_customers", "stg_products", "stg_sales"):
    print(t, con.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0])
EOF
```

---

## 8. Controlled failure demo (retry and monitoring)

1. Trigger the DAG again and set **`strict` = true**.
2. `ingest_csv` succeeds. `validate_data` fails on purpose because exceptions exist, goes to *up for retry*, is retried twice (10 s apart), then is marked **failed**.
3. `load_staging` and `check_kpis` become **upstream_failed** (they never run).

Why: a data-quality failure is deterministic, so retries fail again. Airflow stops the chain and shows exactly where and why.

---

## 9. Run the tasks without Airflow (quick test)

```bash
cd ~/airflow/dags/batnashop
python -c "import tasks; tasks.ingest_csv(); tasks.validate_data(); tasks.load_staging(); tasks.check_kpis()"
```

---

## 10. Reset before a new run or demo

```bash
rm -f ~/batnashop_data/reports/* ~/batnashop_data/output/valid/* \
      ~/batnashop_data/output/exceptions/* ~/batnashop_data/output/batnashop_staging.db \
      ~/batnashop_data/staging/raw/*
```

The source CSVs are not touched. Running the DAG twice is safe (staging is overwritten and tables are replaced, never duplicated).

---

## 11. Optional: reference KPI values

If the instructor provides expected values, save them as `~/batnashop_data/reference/expected_kpis.csv` with columns `metric,expected` (for example `revenue_dzd,61179800`). `check_kpis` will compare them. Without this file the comparison is skipped with a warning.

---

## 12. Troubleshooting

| Problem | Cause and fix |
|---|---|
| `python --version` shows 3.13 or 3.14 | Venv was not created with 3.12. Redo step 2 with `uv venv --python 3.12 venv`. |
| `airflow --version` prints help | Use `airflow version`. |
| DAG not visible in the UI | Check files are in `~/airflow/dags/batnashop/`, then run `airflow dags list-import-errors`. |
| `ModuleNotFoundError: pandas` | venv not activated, or run `uv pip install pandas`. |
| `FileNotFoundError: Fichier source manquant` | A CSV is missing or misnamed in `~/batnashop_data/source/`. |
| Login refused | The file `simple_auth_manager_passwords.json.generated` must keep its exact name. Restore it and restart `airflow standalone`. |
| Odd first column name in CSV | Hidden BOM character. Already handled (files are read as `utf-8-sig`). |
| Port 8080 already used | Stop the other process, or stop and restart `airflow standalone`. |
| `graphviz` warning | Harmless; the UI graph still works. |

---

## 13. Stopping

Press `Ctrl+C` in the terminal running `airflow standalone`.

> **Note:** `airflow standalone` with SQLite is for local/lab use only. A production setup would need PostgreSQL or MySQL as the metadata database and a proper executor.
