#!/bin/bash
# StreamSense AI - Quick Setup Script
set -e

echo "🚀 StreamSense AI Setup Starting..."
echo "====================================="

# Check prerequisites
command -v docker >/dev/null 2>&1 || { echo "❌ Docker is required. Install: https://docs.docker.com/get-docker/"; exit 1; }
command -v python3 >/dev/null 2>&1 || { echo "❌ Python 3.11+ is required."; exit 1; }

PYTHON_VERSION=$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
echo "✅ Python $PYTHON_VERSION detected"

# Create .env if not exists
if [ ! -f .env ]; then
    cp config/env.example .env
    echo "📝 Created .env from template — please add your ANTHROPIC_API_KEY"
fi

# Create Python virtual environment
echo ""
echo "📦 Creating Python virtual environment..."
python3 -m venv venv
source venv/bin/activate
pip install --upgrade pip -q
pip install -r requirements.txt -q
echo "✅ Python dependencies installed"

# Start Docker infrastructure
echo ""
echo "🐳 Starting Docker infrastructure..."
docker-compose up -d zookeeper kafka schema-registry minio postgres mlflow
echo "⏳ Waiting for services to be healthy (30s)..."
sleep 30

# Initialize MinIO buckets
docker-compose up minio-setup

# Initialize Airflow DB
echo ""
echo "⚙️  Initializing Airflow..."
docker-compose up airflow-init

# Start remaining services
docker-compose up -d airflow-webserver airflow-scheduler grafana prometheus

# Train ML models
echo ""
echo "🧠 Training ML models..."
python ml/training/train_models.py --quick-mode --n-samples 10000

echo ""
echo "====================================="
echo "✅ StreamSense AI is ready!"
echo ""
echo "📊 Services:"
echo "   • Streamlit Dashboard: http://localhost:8501"
echo "   • Kafka UI:            http://localhost:8080"
echo "   • Airflow:             http://localhost:8090 (admin/admin)"
echo "   • MLflow:              http://localhost:5000"
echo "   • MinIO Console:       http://localhost:9001"
echo "   • Grafana:             http://localhost:3000 (admin/admin)"
echo ""
echo "🚀 Start producing data:"
echo "   python producer/transaction_producer.py --tps 100"
echo ""
echo "🔥 Start Spark streaming:"
echo "   spark-submit spark_streaming/stream_processor.py"
echo ""
echo "🤖 Start LLM Explainer:"
echo "   python llm/anomaly_explainer.py"
echo ""
echo "📈 Launch Dashboard:"
echo "   streamlit run dashboard/app.py"
