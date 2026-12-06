import json
import sys
import time
import uuid
from datetime import datetime, timezone

import pandas as pd
from confluent_kafka import Producer

from kafka_config import PRODUCER_CONFIG, TRANSACTIONS_TOPIC

limit = int(sys.argv[1]) if len(sys.argv) > 1 else None

producer = Producer(PRODUCER_CONFIG)
df = pd.read_csv("data/paysim.csv", nrows=limit)

for row in df.to_dict(orient="records"):
    row["transaction_id"] = str(uuid.uuid4())
    row["ingestion_timestamp"] = datetime.now(timezone.utc).isoformat()

    producer.produce(TRANSACTIONS_TOPIC, key=row["nameOrig"], value=json.dumps(row))
    producer.poll(0)
    time.sleep(0.1)

producer.flush()
print(f"{len(df)} transactions envoyées")