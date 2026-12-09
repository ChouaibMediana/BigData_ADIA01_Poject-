
# ==========================================
# KAFKA CONFIGURATION
# ==========================================

# Adresse du broker Kafka
import os

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")

# Nom des topics
TRANSACTIONS_TOPIC = "transactions"
ALERTS_TOPIC = "alertes"

# Configuration générale
KAFKA_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS
}

# Configuration Producer
PRODUCER_CONFIG = {
    **KAFKA_CONFIG,
    "client.id": "adia-transaction-producer",
    "acks": "all"
}

# Configuration Consumer
CONSUMER_CONFIG = {
    **KAFKA_CONFIG,
    "group.id": "adia-fraud-consumer",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
}

# Configuration Topics
TOPIC_CONFIG = {
    "transactions": {
        "num_partitions": 3,
        "replication_factor": 1
    },
    "alertes": {
        "num_partitions": 3,
        "replication_factor": 1
    }
}
