# BatnaShop 360 – G09 Apache Airflow

DAG `batnashop_etl`: `ingest_csv → validate_data → load_staging → check_kpis`

**Team:** Mourad Mostafa Saber, Moumen Mesbah, Abdellah Douak, Zidani Abd El Hamid
**Group 1, AI 4th year, University of Batna 2**

> The DAG is triggered **manually** from the Airflow UI. It does not run automatically.

## Requirements
Ubuntu (or WSL 2), internet for the install.

## 1. Setup

```bash
sudo apt update && sudo apt install -y python3-pip python3-venv curl
curl -LsSf https://astral.sh/uv/install.sh | sh && source ~/.bashrc

mkdir -p ~/batnashop && cd ~/batnashop
uv venv --python 3.12 venv
source venv/bin/activate

export AIRFLOW_HOME=~/airflow
PY="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
uv pip install "apache-airflow==3.2.1" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.2.1/constraints-${PY}.txt"
uv pip install pandas
```

## 2. Copy the files
Run from the repo folder:

```bash
mkdir -p ~/airflow/dags/batnashop
cp project/tasks.py project/batnashop_etl.py ~/airflow/dags/batnashop/

mkdir -p ~/batnashop_data/{source,staging/raw,output/valid,output/exceptions,reports,reference}
cp data/source/*.csv ~/batnashop_data/source/
```

## 3. Start Airflow

```bash
cd ~/batnashop && source venv/bin/activate
export AIRFLOW_HOME=~/airflow
airflow standalone
```

## 4. Run the DAG (manual trigger)
1. Open http://localhost:8080
2. Login: user `admin`, password from `cat ~/airflow/simple_auth_manager_passwords.json.generated`
3. Open `batnashop_etl` and click **Trigger**
4. All 4 tasks should turn green

## 5. Check the results

```bash
cat ~/batnashop_data/reports/kpi_report.csv
cat ~/batnashop_data/reports/kpi_checks.csv     # all PASS
```

Expected with our dataset: revenue 61,179,800 DZD, 1,790 valid sales, 9/9 checks PASS.

## Failure demo
Trigger again with `strict = true`: `validate_data` fails, retries twice, then the next tasks are skipped (`upstream_failed`).

## Common problems
- Python is not 3.12: recreate the venv with `uv venv --python 3.12 venv`
- DAG not visible: run `airflow dags list-import-errors`
- Login refused: keep the password file name unchanged and restart Airflow
