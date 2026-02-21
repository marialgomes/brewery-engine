#!/usr/bin/env bash
set -euo pipefail

# Airflow 3.x requires Python 3.10+
AIRFLOW_VERSION="${AIRFLOW_VERSION:-3.1.7}"
PYTHON_VERSION="${PYTHON_VERSION:-$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')}"
EXTRAS="${AIRFLOW_EXTRAS:-google,celery}"

CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

echo "Installing Airflow ${AIRFLOW_VERSION} for Python ${PYTHON_VERSION} (constraints: ${CONSTRAINT_URL})"
pip install "apache-airflow[${EXTRAS}]==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
echo ""
echo "Done. To use the brewery DAGs, set:"
echo "  export AIRFLOW__CORE__DAGS_FOLDER=${REPO_ROOT}/dags"
echo "  export AIRFLOW_HOME=\${AIRFLOW_HOME:-~/airflow}"
echo "Then run: airflow standalone"
