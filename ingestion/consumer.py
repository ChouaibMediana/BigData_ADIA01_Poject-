import json

from confluent_kafka import Consumer, Producer

from kafka_config import CONSUMER_CONFIG, PRODUCER_CONFIG, TRANSACTIONS_TOPIC, ALERTS_TOPIC

consumer = Consumer(CONSUMER_CONFIG)
producer = Producer(PRODUCER_CONFIG)
consumer.subscribe([TRANSACTIONS_TOPIC])

print("En attente de transactions... (Ctrl+C pour arrêter)")

try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Erreur :", msg.error())
            continue

        tx = json.loads(msg.value())

        # Règle simple : gros montant en TRANSFER ou CASH_OUT = suspect
        if tx["type"] in ("TRANSFER", "CASH_OUT") and tx["amount"] > 200000:
            alert = {
                "transaction_id": tx["transaction_id"],
                "nameOrig": tx["nameOrig"],
                "amount": tx["amount"],
                "reason": "Montant élevé (> 200000)",
            }
            producer.produce(ALERTS_TOPIC, key=tx["nameOrig"], value=json.dumps(alert))
            producer.poll(0)
            print("ALERTE :", alert)

        consumer.commit(msg)

except KeyboardInterrupt:
    pass
finally:
    producer.flush()
    consumer.close()