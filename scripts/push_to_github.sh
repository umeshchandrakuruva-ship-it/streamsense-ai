#!/bin/bash
# StreamSense AI - GitHub Repository Setup
# Run this after creating your GitHub repo

set -e

GITHUB_USERNAME=${1:-"your-github-username"}
REPO_NAME="streamsense-ai"

echo "🚀 Setting up GitHub repository..."
echo "Username: $GITHUB_USERNAME"
echo "Repo: $REPO_NAME"
echo ""

# Initialize git
git init
git add .

# Create .gitignore
cat > .gitignore << 'EOF'
# Python
__pycache__/
*.py[cod]
*.egg-info/
venv/
.venv/
dist/
build/
.eggs/

# Secrets & Config
.env
*.key
*.pem
config/secrets/

# ML Artifacts
ml/models/*.pkl
ml/models/*.pt
mlflow.db
mlruns/

# Data
data/raw/
data/processed/
*.parquet
*.delta

# Spark
spark-warehouse/
derby.log

# IDE
.idea/
.vscode/
*.iml

# OS
.DS_Store
Thumbs.db

# Airflow
airflow/logs/
airflow/airflow.db

# Coverage
htmlcov/
.coverage
coverage.xml

# Jupyter
.ipynb_checkpoints/
*.ipynb
EOF

git add .gitignore
git commit -m "🚀 Initial commit: StreamSense AI - Real-Time ML Data Engineering Platform

Features:
- Real-time Kafka streaming with 50K events/sec throughput
- PySpark Structured Streaming with Delta Lake (Bronze/Silver/Gold)
- ML anomaly detection: Isolation Forest + LSTM Autoencoder
- LLM-powered root cause analysis using Claude API
- Autonomous Airflow auto-healing DAGs
- dbt transformations with data quality tests
- Streamlit real-time dashboard
- MLflow experiment tracking + model registry
- GitHub Actions CI/CD pipeline
- Docker Compose full-stack local setup

Tech: Kafka | PySpark | Delta Lake | scikit-learn | PyTorch | Claude API |
      Airflow | dbt | MLflow | Streamlit | MinIO | Docker | GitHub Actions"

# Add remote and push
git remote add origin "https://github.com/$GITHUB_USERNAME/$REPO_NAME.git"
git branch -M main
git push -u origin main

echo ""
echo "✅ Repository pushed to: https://github.com/$GITHUB_USERNAME/$REPO_NAME"
echo ""
echo "Next steps:"
echo "1. Go to GitHub → Settings → Secrets and add:"
echo "   - ANTHROPIC_API_KEY"
echo "   - AWS_ACCESS_KEY_ID (for production)"
echo "   - AWS_SECRET_ACCESS_KEY (for production)"
echo ""
echo "2. Enable GitHub Actions in your repository"
echo "3. Add repository description and topics on GitHub:"
echo "   Topics: kafka pyspark streaming mlops llm airflow dbt delta-lake anomaly-detection"
