"""
StreamSense AI - Anomaly Detection Model Training
Trains Isolation Forest (point anomalies) + LSTM (temporal anomalies)
with full MLflow experiment tracking and model registry.
"""

import logging
import os
import json
import pickle
import warnings
from pathlib import Path
from typing import Tuple

import mlflow
import mlflow.sklearn
import mlflow.pytorch
import numpy as np
import pandas as pd
from sklearn.ensemble import IsolationForest
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import (
    classification_report,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.model_selection import train_test_split
import torch
import torch.nn as nn
from torch.utils.data import DataLoader, TensorDataset

warnings.filterwarnings("ignore")
logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
logger = logging.getLogger("streamsense.ml.training")

MLFLOW_URI = os.getenv("MLFLOW_TRACKING_URI", "http://localhost:5000")
MODEL_OUTPUT_DIR = Path("ml/models")
MODEL_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

FEATURE_COLS = [
    "amount_log", "processing_time_ms", "hour_sin", "hour_cos",
    "is_weekend", "is_high_value", "status_failed", "hour_of_day",
]


# ── Data Generation (for training without live stream) ────────────
def generate_training_data(n_samples: int = 50000, anomaly_rate: float = 0.02) -> pd.DataFrame:
    """
    Generate realistic synthetic transaction data for model training.
    Mirrors the distribution of the Kafka producer output.
    """
    np.random.seed(42)
    n_normal = int(n_samples * (1 - anomaly_rate))
    n_anomaly = n_samples - n_normal

    # Normal transactions (log-normal amount distribution)
    normal = pd.DataFrame({
        "amount": np.random.lognormal(4.0, 1.2, n_normal),
        "processing_time_ms": np.random.exponential(500, n_normal),
        "hour_of_day": np.random.randint(0, 24, n_normal),
        "is_weekend": np.random.choice([0, 1], n_normal, p=[0.71, 0.29]),
        "status_failed": np.random.choice([0, 1], n_normal, p=[0.93, 0.07]),
        "is_anomaly": 0,
        "anomaly_type": None,
    })

    # Anomalous transactions
    anomaly_types = ["VOLUME_SPIKE", "MICRO_TRANSACTION", "PROCESSING_TIMEOUT", "IMPOSSIBLE_GEO"]
    anomalies = []
    per_type = n_anomaly // len(anomaly_types)

    anomalies.append(pd.DataFrame({
        "amount": np.random.uniform(50000, 200000, per_type),
        "processing_time_ms": np.random.exponential(500, per_type),
        "hour_of_day": np.random.randint(0, 24, per_type),
        "is_weekend": np.random.choice([0, 1], per_type),
        "status_failed": np.random.choice([0, 1], per_type, p=[0.5, 0.5]),
        "is_anomaly": 1,
        "anomaly_type": "VOLUME_SPIKE",
    }))

    anomalies.append(pd.DataFrame({
        "amount": np.random.uniform(0.01, 0.10, per_type),
        "processing_time_ms": np.random.exponential(500, per_type),
        "hour_of_day": np.random.randint(0, 24, per_type),
        "is_weekend": np.random.choice([0, 1], per_type),
        "status_failed": np.ones(per_type),
        "is_anomaly": 1,
        "anomaly_type": "MICRO_TRANSACTION",
    }))

    anomalies.append(pd.DataFrame({
        "amount": np.random.lognormal(4.0, 1.2, per_type),
        "processing_time_ms": np.random.uniform(30000, 60000, per_type),
        "hour_of_day": np.random.randint(0, 24, per_type),
        "is_weekend": np.random.choice([0, 1], per_type),
        "status_failed": np.ones(per_type),
        "is_anomaly": 1,
        "anomaly_type": "PROCESSING_TIMEOUT",
    }))

    anomalies.append(pd.DataFrame({
        "amount": np.random.lognormal(4.0, 1.2, per_type),
        "processing_time_ms": np.random.exponential(500, per_type),
        "hour_of_day": np.random.randint(0, 24, per_type),
        "is_weekend": np.random.choice([0, 1], per_type),
        "status_failed": np.random.choice([0, 1], per_type),
        "is_anomaly": 1,
        "anomaly_type": "IMPOSSIBLE_GEO",
    }))

    df = pd.concat([normal] + anomalies, ignore_index=True).sample(frac=1, random_state=42)

    # Feature engineering
    df["amount_log"] = np.log1p(df["amount"])
    df["hour_sin"] = np.sin(df["hour_of_day"] * 2 * np.pi / 24)
    df["hour_cos"] = np.cos(df["hour_of_day"] * 2 * np.pi / 24)
    df["is_high_value"] = (df["amount"] > 10000).astype(int)

    logger.info(
        f"Generated {len(df):,} samples | "
        f"Normal: {(df.is_anomaly==0).sum():,} | "
        f"Anomaly: {(df.is_anomaly==1).sum():,}"
    )
    return df


# ── Isolation Forest ───────────────────────────────────────────────
def train_isolation_forest(
    df: pd.DataFrame,
    contamination: float = 0.02,
    n_estimators: int = 200,
) -> Tuple[IsolationForest, StandardScaler, dict]:
    """
    Train Isolation Forest for point anomaly detection.
    Uses only normal data for unsupervised training (realistic for prod).
    """
    mlflow.set_tracking_uri(MLFLOW_URI)
    mlflow.set_experiment("streamsense-anomaly-detection")

    X = df[FEATURE_COLS].fillna(0)
    y_true = df["is_anomaly"]

    # Train on normal data only (unsupervised approach)
    X_normal = X[y_true == 0]

    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)
    X_normal_scaled = scaler.transform(X_normal)

    with mlflow.start_run(run_name="isolation-forest-v1") as run:
        mlflow.log_params({
            "model_type": "IsolationForest",
            "n_estimators": n_estimators,
            "contamination": contamination,
            "n_features": len(FEATURE_COLS),
            "training_samples": len(X_normal),
            "feature_cols": json.dumps(FEATURE_COLS),
        })

        model = IsolationForest(
            n_estimators=n_estimators,
            contamination=contamination,
            max_samples="auto",
            random_state=42,
            n_jobs=-1,
        )
        model.fit(X_normal_scaled)

        # Evaluate
        scores = model.decision_function(X_scaled)
        predictions = model.predict(X_scaled)
        # Convert: -1 (anomaly) → 1, 1 (normal) → 0
        y_pred = np.where(predictions == -1, 1, 0)

        metrics = {
            "f1_score": f1_score(y_true, y_pred),
            "precision": precision_score(y_true, y_pred),
            "recall": recall_score(y_true, y_pred),
            "roc_auc": roc_auc_score(y_true, -scores),  # Negate: lower score = more anomalous
        }

        mlflow.log_metrics(metrics)
        mlflow.sklearn.log_model(
            model,
            "isolation_forest",
            registered_model_name="streamsense-isolation-forest",
        )

        # Save scaler
        scaler_path = MODEL_OUTPUT_DIR / "scaler.pkl"
        with open(scaler_path, "wb") as f:
            pickle.dump(scaler, f)
        mlflow.log_artifact(str(scaler_path))

        logger.info(f"✅ Isolation Forest trained | Run ID: {run.info.run_id}")
        logger.info(f"   F1: {metrics['f1_score']:.4f} | AUC: {metrics['roc_auc']:.4f}")

    return model, scaler, metrics


# ── LSTM Autoencoder for Temporal Anomalies ────────────────────────
class LSTMAutoencoder(nn.Module):
    """
    LSTM Autoencoder for detecting temporal sequence anomalies.
    High reconstruction error = anomalous pattern.
    """

    def __init__(self, input_size: int, hidden_size: int = 64, num_layers: int = 2):
        super().__init__()
        self.input_size = input_size
        self.hidden_size = hidden_size

        # Encoder
        self.encoder = nn.LSTM(
            input_size=input_size,
            hidden_size=hidden_size,
            num_layers=num_layers,
            batch_first=True,
            dropout=0.2,
        )

        # Decoder
        self.decoder = nn.LSTM(
            input_size=hidden_size,
            hidden_size=hidden_size,
            num_layers=num_layers,
            batch_first=True,
            dropout=0.2,
        )
        self.output_layer = nn.Linear(hidden_size, input_size)

    def forward(self, x: torch.Tensor) -> Tuple[torch.Tensor, torch.Tensor]:
        seq_len = x.size(1)

        # Encode
        _, (hidden, cell) = self.encoder(x)

        # Repeat hidden state for decoding
        decoder_input = hidden[-1].unsqueeze(1).repeat(1, seq_len, 1)

        # Decode
        decoder_output, _ = self.decoder(decoder_input, (hidden, cell))
        reconstruction = self.output_layer(decoder_output)

        return reconstruction, hidden


def create_sequences(data: np.ndarray, seq_length: int = 10) -> np.ndarray:
    """Create sliding window sequences for LSTM training."""
    sequences = []
    for i in range(len(data) - seq_length):
        sequences.append(data[i : i + seq_length])
    return np.array(sequences)


def train_lstm_autoencoder(
    df: pd.DataFrame,
    seq_length: int = 10,
    hidden_size: int = 64,
    epochs: int = 30,
    batch_size: int = 256,
) -> Tuple[LSTMAutoencoder, StandardScaler, float]:
    """Train LSTM Autoencoder for temporal anomaly detection."""
    mlflow.set_tracking_uri(MLFLOW_URI)

    # Sort by time and use only normal data
    X = df[FEATURE_COLS].fillna(0).values
    y = df["is_anomaly"].values

    scaler = StandardScaler()
    X_scaled = scaler.fit_transform(X)

    # Train only on normal sequences
    X_normal = X_scaled[y == 0]
    sequences = create_sequences(X_normal, seq_length)

    X_tensor = torch.FloatTensor(sequences)
    dataset = TensorDataset(X_tensor, X_tensor)
    loader = DataLoader(dataset, batch_size=batch_size, shuffle=True, num_workers=2)

    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    model = LSTMAutoencoder(input_size=len(FEATURE_COLS), hidden_size=hidden_size).to(device)
    optimizer = torch.optim.Adam(model.parameters(), lr=1e-3, weight_decay=1e-5)
    scheduler = torch.optim.lr_scheduler.ReduceLROnPlateau(optimizer, patience=3)
    criterion = nn.MSELoss()

    with mlflow.start_run(run_name="lstm-autoencoder-v1") as run:
        mlflow.log_params({
            "model_type": "LSTMAutoencoder",
            "seq_length": seq_length,
            "hidden_size": hidden_size,
            "epochs": epochs,
            "batch_size": batch_size,
            "device": str(device),
            "n_features": len(FEATURE_COLS),
        })

        best_loss = float("inf")
        for epoch in range(epochs):
            model.train()
            epoch_loss = 0.0
            for batch_x, _ in loader:
                batch_x = batch_x.to(device)
                optimizer.zero_grad()
                reconstruction, _ = model(batch_x)
                loss = criterion(reconstruction, batch_x)
                loss.backward()
                torch.nn.utils.clip_grad_norm_(model.parameters(), 1.0)
                optimizer.step()
                epoch_loss += loss.item()

            avg_loss = epoch_loss / len(loader)
            scheduler.step(avg_loss)

            if avg_loss < best_loss:
                best_loss = avg_loss
                torch.save(model.state_dict(), MODEL_OUTPUT_DIR / "lstm_best.pt")

            if epoch % 5 == 0:
                logger.info(f"  Epoch [{epoch+1}/{epochs}] Loss: {avg_loss:.6f}")
                mlflow.log_metric("train_loss", avg_loss, step=epoch)

        # Compute threshold using 99th percentile of reconstruction errors
        model.eval()
        all_errors = []
        all_sequences = create_sequences(X_scaled, seq_length)
        all_tensor = torch.FloatTensor(all_sequences).to(device)

        with torch.no_grad():
            recon, _ = model(all_tensor)
            errors = ((all_tensor - recon) ** 2).mean(dim=(1, 2)).cpu().numpy()

        normal_errors = errors[: len(X_normal) - seq_length]
        threshold = float(np.percentile(normal_errors, 99))

        mlflow.log_metrics({"best_loss": best_loss, "anomaly_threshold": threshold})
        mlflow.pytorch.log_model(
            model,
            "lstm_autoencoder",
            registered_model_name="streamsense-lstm-autoencoder",
        )

        logger.info(f"✅ LSTM Autoencoder trained | Threshold: {threshold:.6f}")

    return model, scaler, threshold


# ── Model Inference (for streaming scoring) ───────────────────────
class AnomalyScorer:
    """
    Production inference class combining both models.
    Used by the Spark UDF for real-time scoring.
    """

    def __init__(self, if_model, scaler, threshold: float):
        self.if_model = if_model
        self.scaler = scaler
        self.threshold = threshold

    def score(self, features: dict) -> dict:
        """Score a single event and return anomaly decision + confidence."""
        X = np.array([[features.get(col, 0) for col in FEATURE_COLS]])
        X_scaled = self.scaler.transform(X)

        if_score = float(self.if_model.decision_function(X_scaled)[0])
        is_anomaly = bool(self.if_model.predict(X_scaled)[0] == -1)

        # Normalize to [0, 1] confidence
        confidence = max(0, min(1, (-if_score + 0.5) / 1.0))

        return {
            "is_anomaly": is_anomaly,
            "anomaly_confidence": confidence,
            "isolation_forest_score": if_score,
            "model_version": "1.0",
        }

    def save(self, path: str):
        with open(path, "wb") as f:
            pickle.dump(self, f)

    @classmethod
    def load(cls, path: str) -> "AnomalyScorer":
        with open(path, "rb") as f:
            return pickle.load(f)


if __name__ == "__main__":
    logger.info("🚀 StreamSense AI - Model Training Pipeline")

    # Generate training data
    df = generate_training_data(n_samples=100000, anomaly_rate=0.02)

    # Train Isolation Forest
    logger.info("\n📊 Training Isolation Forest...")
    if_model, scaler, if_metrics = train_isolation_forest(df)
    logger.info(f"IF Metrics: {if_metrics}")

    # Train LSTM Autoencoder
    logger.info("\n📊 Training LSTM Autoencoder...")
    lstm_model, lstm_scaler, threshold = train_lstm_autoencoder(df, epochs=20)

    # Save combined scorer
    scorer = AnomalyScorer(if_model, scaler, threshold)
    scorer.save(str(MODEL_OUTPUT_DIR / "anomaly_scorer.pkl"))
    logger.info(f"\n✅ All models saved to {MODEL_OUTPUT_DIR}")
    logger.info("Models registered in MLflow Model Registry")
    logger.info(f"MLflow UI: {MLFLOW_URI}")
