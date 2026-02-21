#!/bin/bash

set -e

echo "Setting up Airflow to test brewery_pipeline DAG"
echo "================================================"
echo ""

if [ ! -f "requirements.txt" ]; then
    echo "Error: Run this script from the root of the brewery-engine project"
    exit 1
fi

PYTHON_CMD=""
for py_cmd in python3.13 python3.12 python3.11 python3.10; do
    if command -v $py_cmd &> /dev/null; then
        PYTHON_CMD=$py_cmd
        break
    fi
done

if [ -z "$PYTHON_CMD" ]; then
    echo "Python 3.10+ not found. Please install Python 3.10 or higher."
    exit 1
fi

PYTHON_VERSION=$($PYTHON_CMD --version 2>&1 | awk '{print $2}')
echo "Using Python $PYTHON_VERSION ($PYTHON_CMD)"

if [ ! -d ".venv" ]; then
    echo "Creating virtual environment..."
    $PYTHON_CMD -m venv .venv
fi

source .venv/bin/activate

echo "Upgrading pip..."
pip install --upgrade pip --quiet

if ! command -v airflow &> /dev/null; then
    echo "Installing Airflow..."

    export AIRFLOW_HOME=${AIRFLOW_HOME:-~/airflow}

    if [ -f "scripts/install_airflow.sh" ]; then
        ./scripts/install_airflow.sh
    else
        PYTHON_VERSION_SHORT=$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
        AIRFLOW_VERSION=3.1.7
        CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION_SHORT}.txt"
        pip install "apache-airflow[google,celery]==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
    fi

    echo "Airflow installed successfully"
else
    echo "Airflow already installed"
fi

export AIRFLOW_HOME=${AIRFLOW_HOME:-~/airflow}
REPO_ROOT=$(pwd)
export AIRFLOW__CORE__DAGS_FOLDER="${REPO_ROOT}/dags"

echo ""
echo "Configuration:"
echo "AIRFLOW_HOME: $AIRFLOW_HOME"
echo "DAGs folder: $AIRFLOW__CORE__DAGS_FOLDER"
echo ""

if [ ! -d "dags" ]; then
    echo "Error: dags folder not found"
    exit 1
fi

DAG_COUNT=$(find dags -name "*.py" -type f | wc -l)
echo "Found $DAG_COUNT Python file(s) in dags/"

if [ -z "$BREWERY_PROJECT_ROOT" ]; then
    export BREWERY_PROJECT_ROOT="$REPO_ROOT"
fi

SA_FILE="$REPO_ROOT/credentials/service-account-key.json"
if [ -f "$SA_FILE" ]; then
    export GOOGLE_APPLICATION_CREDENTIALS="$SA_FILE"

    if command -v python3 &>/dev/null; then
        GCP_PROJECT=$(python3 -c "import json; print(json.load(open('$SA_FILE'))['project_id'])" 2>/dev/null || echo "")
        if [ -n "$GCP_PROJECT" ]; then
            export GOOGLE_CLOUD_PROJECT="$GCP_PROJECT"
            export GCLOUD_PROJECT="$GCP_PROJECT"
            export GCP_PROJECT="$GCP_PROJECT"
        fi
    fi
fi

if [ -z "$GOOGLE_CLOUD_PROJECT" ] && [ -z "$GCLOUD_PROJECT" ]; then
    GCP_PROJECT=$(gcloud config get-value project 2>/dev/null || echo "")
    if [ -n "$GCP_PROJECT" ]; then
        export GOOGLE_CLOUD_PROJECT="$GCP_PROJECT"
        export GCLOUD_PROJECT="$GCP_PROJECT"
        export GCP_PROJECT="$GCP_PROJECT"
    else
        export GCP_PROJECT="dataeng-prod-487914"
        export GOOGLE_CLOUD_PROJECT="dataeng-prod-487914"
        export GCLOUD_PROJECT="dataeng-prod-487914"
    fi
fi

echo ""
echo "Starting Airflow..."
echo "Web UI: http://localhost:8080"
echo "Stop with Ctrl+C"
echo "================================================"
echo ""

airflow standalone