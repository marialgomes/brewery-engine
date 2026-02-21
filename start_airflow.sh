#!/bin/bash

# Script para instalar e iniciar o Airflow localmente para testar a DAG

set -e

echo "🚀 Configurando Airflow para testar a DAG brewery_pipeline"
echo "============================================================"
echo ""

# Verificar se estamos no diretório correto
if [ ! -f "requirements.txt" ]; then
    echo "❌ Erro: Execute este script a partir da raiz do projeto brewery-engine"
    exit 1
fi

# Verificar se Python 3.10+ está disponível
PYTHON310_CMD=""
for py_cmd in python3.13 python3.12 python3.11 python3.10; do
    if command -v $py_cmd &> /dev/null; then
        PYTHON310_CMD=$py_cmd
        break
    fi
done

if [ -z "$PYTHON310_CMD" ]; then
    echo "❌ Python 3.10+ não encontrado!"
    echo ""
    echo "Para usar Airflow 3.x, você precisa de Python 3.10 ou superior."
    echo ""
    echo "Execute o script de instalação:"
    echo "  ./install_python310_and_airflow.sh"
    echo ""
    echo "Ou instale Python 3.10+ manualmente e execute este script novamente."
    exit 1
fi

PYTHON_VERSION=$($PYTHON310_CMD --version 2>&1 | awk '{print $2}')
echo "✅ Usando Python $PYTHON_VERSION ($PYTHON310_CMD)"

# Criar/ativar ambiente virtual com Python 3.10+
if [ ! -d ".venv" ]; then
    echo "📦 Criando ambiente virtual com Python $PYTHON_VERSION..."
    $PYTHON310_CMD -m venv .venv
fi

echo "🔌 Ativando ambiente virtual..."
source .venv/bin/activate

# Upgrade pip
echo "⬆️  Atualizando pip..."
pip install --upgrade pip --quiet

# Verificar se Airflow está instalado
if ! command -v airflow &> /dev/null; then
    echo "📥 Airflow não encontrado. Instalando..."
    echo ""
    
    # Configurar AIRFLOW_HOME se não estiver definido
    export AIRFLOW_HOME=${AIRFLOW_HOME:-~/airflow}
    echo "📁 AIRFLOW_HOME: $AIRFLOW_HOME"
    
    # Instalar Airflow usando o script do projeto
    if [ -f "scripts/install_airflow.sh" ]; then
        echo "📦 Instalando Airflow usando script do projeto..."
        ./scripts/install_airflow.sh
    else
        echo "❌ Script de instalação não encontrado. Instalando manualmente..."
        PYTHON_VERSION=$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
        
        # Usar Airflow 3.x (já verificamos que Python 3.10+ está disponível)
        AIRFLOW_VERSION=3.1.7
        
        CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
        
        echo "Instalando Airflow ${AIRFLOW_VERSION} para Python ${PYTHON_VERSION}..."
        pip install "apache-airflow[google,celery]==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
    fi
    
    echo ""
    echo "✅ Airflow instalado com sucesso!"
else
    echo "✅ Airflow já está instalado"
fi

# Configurar variáveis de ambiente do Airflow
export AIRFLOW_HOME=${AIRFLOW_HOME:-~/airflow}
REPO_ROOT=$(pwd)
# A pasta de DAGs está em dags/dags/, mas o Airflow pode procurar recursivamente
export AIRFLOW__CORE__DAGS_FOLDER="${REPO_ROOT}/dags"

echo ""
echo "⚙️  Configuração do Airflow:"
echo "   AIRFLOW_HOME: $AIRFLOW_HOME"
echo "   DAGs Folder: $AIRFLOW__CORE__DAGS_FOLDER"
echo ""

# Verificar se a pasta de DAGs existe
if [ ! -d "dags" ]; then
    echo "⚠️  Aviso: Pasta 'dags' não encontrada!"
    echo "   Verifique se você está no diretório correto do projeto"
    exit 1
fi

# Verificar se há DAGs na pasta
DAG_COUNT=$(find dags -name "*.py" -type f | wc -l)
if [ "$DAG_COUNT" -eq 0 ]; then
    echo "⚠️  Aviso: Nenhum arquivo Python encontrado na pasta dags/"
else
    echo "✅ Encontrados $DAG_COUNT arquivo(s) Python na pasta dags/"
fi

# Verificar variáveis de ambiente do GCP (opcional, mas recomendado)
if [ -z "$GOOGLE_APPLICATION_CREDENTIALS" ]; then
    echo ""
    echo "⚠️  Aviso: GOOGLE_APPLICATION_CREDENTIALS não está configurado"
    echo "   A DAG pode precisar de credenciais GCP para funcionar completamente"
    echo "   Configure com: export GOOGLE_APPLICATION_CREDENTIALS=\"/caminho/para/credenciais.json\""
fi

if [ -z "$BREWERY_PROJECT_ROOT" ]; then
    export BREWERY_PROJECT_ROOT="$REPO_ROOT"
    echo "✅ BREWERY_PROJECT_ROOT configurado: $BREWERY_PROJECT_ROOT"
fi

# Configurar credenciais GCP se disponíveis
SA_CREDENTIALS_FILE="$REPO_ROOT/credentials/service-account-key.json"
if [ -f "$SA_CREDENTIALS_FILE" ]; then
    export GOOGLE_APPLICATION_CREDENTIALS="$SA_CREDENTIALS_FILE"
    echo "✅ GOOGLE_APPLICATION_CREDENTIALS configurado: $SA_CREDENTIALS_FILE"
    
    # Extrair project_id do JSON da service account
    if command -v python3 &>/dev/null; then
        GCP_PROJECT_FROM_SA=$(python3 -c "import json; print(json.load(open('$SA_CREDENTIALS_FILE'))['project_id'])" 2>/dev/null || echo "")
        if [ -n "$GCP_PROJECT_FROM_SA" ]; then
            export GOOGLE_CLOUD_PROJECT="$GCP_PROJECT_FROM_SA"
            export GCLOUD_PROJECT="$GCP_PROJECT_FROM_SA"
            export GCP_PROJECT="$GCP_PROJECT_FROM_SA"
            echo "✅ GOOGLE_CLOUD_PROJECT configurado: $GCP_PROJECT_FROM_SA"
            echo "✅ GCP_PROJECT configurado: $GCP_PROJECT_FROM_SA"
        fi
    fi
else
    echo "⚠️  Service Account não encontrada em: $SA_CREDENTIALS_FILE"
    echo "   Configure GOOGLE_APPLICATION_CREDENTIALS manualmente ou use:"
    echo "   gcloud auth application-default login"
fi

# Configurar projeto de quota se não estiver definido
if [ -z "$GOOGLE_CLOUD_PROJECT" ] && [ -z "$GCLOUD_PROJECT" ]; then
    # Tentar obter do gcloud config
    GCP_PROJECT=$(gcloud config get-value project 2>/dev/null || echo "")
    if [ -n "$GCP_PROJECT" ]; then
        export GOOGLE_CLOUD_PROJECT="$GCP_PROJECT"
        export GCLOUD_PROJECT="$GCP_PROJECT"
        export GCP_PROJECT="$GCP_PROJECT"
        echo "✅ GOOGLE_CLOUD_PROJECT configurado do gcloud: $GCP_PROJECT"
    else
        # Usar projeto padrão se não estiver configurado
        export GCP_PROJECT="dataeng-prod-487914"
        export GOOGLE_CLOUD_PROJECT="dataeng-prod-487914"
        export GCLOUD_PROJECT="dataeng-prod-487914"
        echo "✅ Usando projeto padrão: dataeng-prod-487914"
    fi
fi

echo ""
echo "🎯 Iniciando Airflow..."
echo "   Acesse a interface web em: http://localhost:8080"
echo "   Na primeira execução, a senha do admin será exibida no terminal"
echo ""
echo "   Para parar o Airflow, pressione Ctrl+C"
echo ""
echo "============================================================"
echo ""

# Iniciar Airflow standalone
airflow standalone
