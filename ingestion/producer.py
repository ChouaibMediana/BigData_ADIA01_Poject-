import json
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd
from confluent_kafka import Producer

sys.path.insert(0, str(Path(__file__).parent))
from kafka_config import PRODUCER_CONFIG, TRANSACTIONS_TOPIC

BASE = Path(__file__).resolve().parent.parent
CSV_PATH = BASE / "data" / "paysim.csv"
SCHEMA_PATH = Path(__file__).parent / "schemas" / "transaction_schema.json"

NAMESPACE = uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
DELAY = 0.1  # 10 messages/s environ


def transaction_id_stable(row: dict, numero: int) -> str:
    """Génère un ID stable à partir des caractéristiques de transaction."""
    donnees = {
        key: row[key]
        for key in [
            "step", "type", "amount", "nameOrig",
            "oldbalanceOrg", "newbalanceOrig",
            "nameDest", "oldbalanceDest", "newbalanceDest"
        ]
    }

    canonique = json.dumps(
        donnees,
        sort_keys=True,
        ensure_ascii=False,
        default=str
    )

    return str(uuid.uuid5(NAMESPACE, f"{numero}:{canonique}"))


def construire_message(row: dict, numero: int) -> dict:
    """Construit une transaction sans aucun label de fraude."""

    return {
        "transaction_id": transaction_id_stable(row, numero),
        "step": int(row["step"]),
        "type": str(row["type"]),
        "amount": float(row["amount"]),
        "nameOrig": str(row["nameOrig"]),
        "oldbalanceOrg": float(row["oldbalanceOrg"]),
        "newbalanceOrig": float(row["newbalanceOrig"]),
        "nameDest": str(row["nameDest"]),
        "oldbalanceDest": float(row["oldbalanceDest"]),
        "newbalanceDest": float(row["newbalanceDest"]),
        "ingestion_timestamp": datetime.now(timezone.utc).isoformat(),
    }


def charger_validateur():
    from jsonschema import Draft202012Validator, FormatChecker

    schema = json.loads(
        SCHEMA_PATH.read_text(encoding="utf-8")
    )

    return Draft202012Validator(
        schema,
        format_checker=FormatChecker()
    )


def main() -> int:

    args = [a for a in sys.argv[1:] if a != "--dry-run"]
    dry_run = "--dry-run" in sys.argv
    limit = int(args[0]) if args else None

    validateur = charger_validateur()

    producer = None if dry_run else Producer(PRODUCER_CONFIG)

    valides = rejetes = echecs = 0

    def on_delivery(err, msg):
        nonlocal echecs

        if err is not None:
            echecs += 1
            print(
                f"ÉCHEC livraison : {err}",
                file=sys.stderr
            )

    df = pd.read_csv(CSV_PATH, nrows=limit)

    for numero, row in enumerate(
        df.to_dict(orient="records"),
        start=1
    ):

        message = construire_message(row, numero)

        # Validation du message
        erreurs = list(validateur.iter_errors(message))

        if erreurs:
            rejetes += 1
            print(
                f"Ligne {numero} rejetée : {erreurs[0].message}",
                file=sys.stderr
            )
            continue

        # Vérification supplémentaire : aucun label autorisé
        assert "isFraud" not in message
        assert "isFlaggedFraud" not in message

        if dry_run:

            print(
                json.dumps(message, ensure_ascii=False)
            )

        else:

            while True:
                try:
                    producer.produce(
                        TRANSACTIONS_TOPIC,
                        key=message["nameOrig"].encode("utf-8"),
                        value=json.dumps(message).encode("utf-8"),
                        callback=on_delivery,
                    )
                    break

                except BufferError:
                    producer.poll(1)

            producer.poll(0)
            time.sleep(DELAY)

        valides += 1

    reste = 0

    if producer is not None:
        reste = producer.flush(10)

    print(
        f"Terminé : {valides} message(s) accepté(s), "
        f"{rejetes} rejeté(s), "
        f"{echecs} échec(s) de livraison, "
        f"{reste} message(s) restant(s)."
    )

    return 0 if rejetes == 0 and echecs == 0 and reste == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
