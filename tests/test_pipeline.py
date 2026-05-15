"""
StreamSense AI - Unit Tests
Tests for core pipeline components without requiring running infrastructure.
"""

import json
import pytest
from unittest.mock import MagicMock, patch
from datetime import datetime, timezone


# ── Producer Tests ─────────────────────────────────────────────────
class TestTransactionGenerator:

    def test_generate_normal_transaction(self):
        from producer.transaction_producer import generate_transaction

        txn = generate_transaction(inject_anomaly=False)

        assert txn["event_id"] is not None
        assert txn["event_type"] == "TRANSACTION"
        assert txn["amount"] > 0
        assert txn["is_anomaly"] is False
        assert txn["anomaly_type"] is None
        assert txn["schema_version"] == "1.0"

    def test_generate_volume_spike_anomaly(self):
        from producer.transaction_producer import generate_transaction

        txn = generate_transaction(inject_anomaly=True, anomaly_type="volume_spike")

        assert txn["is_anomaly"] is True
        assert txn["amount"] >= 50000
        assert txn["anomaly_type"] == "VOLUME_SPIKE"

    def test_generate_micro_transaction_anomaly(self):
        from producer.transaction_producer import generate_transaction

        txn = generate_transaction(inject_anomaly=True, anomaly_type="volume_drop")

        assert txn["is_anomaly"] is True
        assert txn["amount"] < 0.15
        assert txn["anomaly_type"] == "MICRO_TRANSACTION"

    def test_generate_geo_anomaly(self):
        from producer.transaction_producer import generate_transaction

        txn = generate_transaction(inject_anomaly=True, anomaly_type="geo_impossible")

        assert txn["is_anomaly"] is True
        assert txn["region"].startswith("UNKNOWN")
        assert txn["anomaly_type"] == "IMPOSSIBLE_GEO"

    def test_transaction_has_required_fields(self):
        from producer.transaction_producer import generate_transaction

        txn = generate_transaction()
        required_fields = [
            "event_id", "event_type", "timestamp", "ingestion_ts",
            "transaction_id", "user_id", "amount", "currency",
            "payment_method", "region", "status", "processing_time_ms",
        ]
        for field in required_fields:
            assert field in txn, f"Missing required field: {field}"

    def test_anomaly_injection_schedule_low_rate(self):
        from producer.transaction_producer import anomaly_injection_schedule

        gen = anomaly_injection_schedule()
        results = [next(gen) for _ in range(1000)]
        anomaly_count = sum(1 for inject, _ in results if inject)
        anomaly_rate = anomaly_count / 1000

        # Should be approximately 2% ± 2%
        assert 0.0 <= anomaly_rate <= 0.06, f"Anomaly rate {anomaly_rate:.2%} out of expected range"

    def test_logistics_event_generation(self):
        from producer.transaction_producer import generate_logistics_event

        event = generate_logistics_event(inject_anomaly=False)
        assert event["event_type"] == "LOGISTICS"
        assert event["is_anomaly"] is False
        assert event["weight_lbs"] > 0

        anomaly_event = generate_logistics_event(inject_anomaly=True)
        assert anomaly_event["is_anomaly"] is True
        assert anomaly_event["anomaly_type"] == "DELIVERY_LOOP"


# ── LLM Explainer Tests ────────────────────────────────────────────
class TestAnomalyContextStore:

    def test_add_and_retrieve(self):
        from llm.anomaly_explainer import AnomalyContextStore

        store = AnomalyContextStore(window_size=5)
        anomaly = {
            "event_timestamp": "2024-01-01T12:00:00Z",
            "anomaly_type": "VOLUME_SPIKE",
            "region": "US-EAST",
            "amount": 150000.0,
        }
        store.add(anomaly)
        recent = store.get_recent(5)
        assert len(recent) == 1
        assert recent[0]["type"] == "VOLUME_SPIKE"

    def test_sliding_window(self):
        from llm.anomaly_explainer import AnomalyContextStore

        store = AnomalyContextStore(window_size=3)
        for i in range(5):
            store.add({
                "event_timestamp": f"2024-01-01T12:0{i}:00Z",
                "anomaly_type": f"TYPE_{i}",
                "region": "US-EAST",
                "amount": 100.0,
            })

        # Should only have last 3
        recent = store.get_recent(10)
        assert len(recent) == 3
        assert recent[-1]["type"] == "TYPE_4"

    def test_anomaly_rate(self):
        from llm.anomaly_explainer import AnomalyContextStore

        store = AnomalyContextStore(window_size=10)
        for i in range(5):
            store.add({"event_timestamp": "ts", "anomaly_type": "TYPE", "region": "R", "amount": 100.0})

        rate = store.get_anomaly_rate()
        assert rate == 0.5


class TestPromptBuilding:

    def test_build_anomaly_prompt_basic(self):
        from llm.anomaly_explainer import build_anomaly_prompt

        anomaly = {
            "event_id": "test-123",
            "anomaly_type": "VOLUME_SPIKE",
            "amount": 150000.0,
            "region": "US-EAST",
        }
        prompt = build_anomaly_prompt(anomaly)

        assert "VOLUME_SPIKE" in prompt
        assert "150000" in prompt
        assert len(prompt) > 100

    def test_build_anomaly_prompt_with_context(self):
        from llm.anomaly_explainer import build_anomaly_prompt

        anomaly = {"event_id": "test-123", "anomaly_type": "VOLUME_SPIKE", "amount": 150000.0}
        history = [
            {"timestamp": "12:00:00", "type": "PROCESSING_TIMEOUT", "region": "US-EAST", "amount": 500.0}
        ]
        prompt = build_anomaly_prompt(anomaly, historical_context=history)

        assert "PROCESSING_TIMEOUT" in prompt  # History injected


# ── ML Training Tests ──────────────────────────────────────────────
class TestDataGeneration:

    def test_generate_training_data_shape(self):
        from ml.training.train_models import generate_training_data

        df = generate_training_data(n_samples=1000, anomaly_rate=0.02)

        assert len(df) == 1000
        assert "is_anomaly" in df.columns
        assert "amount" in df.columns
        assert "amount_log" in df.columns

    def test_anomaly_rate_matches_target(self):
        from ml.training.train_models import generate_training_data

        df = generate_training_data(n_samples=10000, anomaly_rate=0.05)
        actual_rate = df["is_anomaly"].mean()

        assert abs(actual_rate - 0.05) < 0.02

    def test_feature_engineering(self):
        from ml.training.train_models import generate_training_data, FEATURE_COLS

        df = generate_training_data(n_samples=100)
        for col in FEATURE_COLS:
            assert col in df.columns, f"Feature column missing: {col}"


class TestAnomalyScorer:

    def test_scorer_prediction(self):
        from ml.training.train_models import generate_training_data, AnomalyScorer
        from sklearn.ensemble import IsolationForest
        from sklearn.preprocessing import StandardScaler
        from ml.training.train_models import FEATURE_COLS
        import numpy as np

        # Train minimal model for test
        df = generate_training_data(n_samples=500)
        X = df[FEATURE_COLS].fillna(0)
        scaler = StandardScaler()
        X_scaled = scaler.fit_transform(X)

        model = IsolationForest(n_estimators=10, random_state=42)
        model.fit(X_scaled)

        scorer = AnomalyScorer(model, scaler, threshold=0.1)

        # Test with normal features
        normal_features = {col: 0.0 for col in FEATURE_COLS}
        normal_features["amount_log"] = 5.0  # ~$148 transaction
        result = scorer.score(normal_features)

        assert "is_anomaly" in result
        assert "anomaly_confidence" in result
        assert 0 <= result["anomaly_confidence"] <= 1
        assert isinstance(result["is_anomaly"], bool)


# ── Integration Tests ──────────────────────────────────────────────
class TestPipelineIntegration:

    @pytest.mark.integration
    def test_kafka_producer_sends_message(self):
        """Test that producer can publish to Kafka (requires running Kafka)."""
        from producer.transaction_producer import generate_transaction
        from confluent_kafka import Producer, Consumer

        producer = Producer({"bootstrap.servers": "localhost:9092"})
        txn = generate_transaction()

        delivered = []

        def delivery_callback(err, msg):
            if not err:
                delivered.append(msg)

        producer.produce(
            topic="streamsense.test",
            value=json.dumps(txn).encode(),
            callback=delivery_callback,
        )
        producer.flush(timeout=10)

        assert len(delivered) == 1


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
