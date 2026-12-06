from confluent_kafka.admin import (
    AdminClient,
    NewTopic
)

from kafka_config import KAFKA_CONFIG

# Connexion à Kafka
admin = AdminClient(KAFKA_CONFIG)

# Topics à créer
topics = [
    NewTopic(
        topic="transactions",
        num_partitions=3,
        replication_factor=1
    ),
    NewTopic(
        topic="alertes",
        num_partitions=3,
        replication_factor=1
    )
]

# Création
results = admin.create_topics(topics)

for topic, future in results.items():
    try:
        future.result()
        print(f"Topic {topic} créé avec succès")

    except Exception as e:
        if "TOPIC_ALREADY_EXISTS" in str(e):
            print(f"Topic {topic} existe déjà")
        else:
            print(f"Erreur : {e}")