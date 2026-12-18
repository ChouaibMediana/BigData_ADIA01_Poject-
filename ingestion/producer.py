"""
Producer Kafka — ADIA-01 détection de fraude bancaire.
Rôle de Chouaib : lire PaySim, publier dans le topic `transactions`.
Salah consomme ce topic avec Spark et applique le modèle MLlib.

Corrections par rapport à la première version :
1. isFraud / isFlaggedFraud RETIRÉS avant publication : ce sont les réponses,
   inconnues au moment de prédire dans une vraie banque (fuite de label).
   Ils sont écrits à part dans labels_evaluation.csv pour l'évaluation.
   L'entraînement lit le fichier PaySim complet, avec le label.
2. transaction_id STABLE (uuid5) : rejouer le script republie les mêmes IDs,
   donc les doublons sont détectables. Un uuid4 neuf rendrait la même
   transaction méconnaissable à chaque rejeu.
3. Validation de chaque message contre schemas/transaction_schema.json.
4. Callback de livraison : chaque échec d'envoi est affiché, pas perdu.
5. Types convertis explicitement (int/float/str) avant json.dumps.

Usage :
  python ingestion/producer.py 500          # envoie 500 transactions
  python ingestion/producer.py --dry-run 5  # affiche le JSON, sans Kafka
"""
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
LABELS_PATH = BASE / "labels_evaluation.csv"
NAMESPACE = uuid.UUID("6ba7b810-9dad-11d1-80b4-00c04fd430c8")
DELAY = 0.1  # secondes entre messages (simulation 10 msg/s)


def transaction_id_stable(row: dict, numero: int) -> str:
    """Même ligne rejouée = même ID. Le numéro distingue deux lignes
    identiques du fichier (deux transactions réelles distinctes)."""
    canonique = json.dumps(row, sort_keys=True, ensure_ascii=False, default=str)
    return str(uuid.uuid5(NAMESPACE, f"{numero}:{canonique}"))


def construire_message(row: dict, numero: int) -> dict:
    """Message publié dans Kafka : uniquement ce qu'on connaît au moment
    de la transaction. Jamais isFraud / isFlaggedFraud."""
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
    try:
        from jsonschema import Draft202012Validator
    except ImportError:
        print("Attention : pip install jsonschema pour valider le contrat.",
              file=sys.stderr)
        return None
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    return Draft202012Validator(schema)


def main() -> int:
    args = [a for a in sys.argv[1:] if a != "--dry-run"]
    dry_run = "--dry-run" in sys.argv
    limit = int(args[0]) if args else None

    validateur = charger_validateur()
    producer = None if dry_run else Producer(PRODUCER_CONFIG)
    envoyes = rejetes = echecs = 0

    def on_delivery(err, msg):
        nonlocal echecs
        if err is not None:
            echecs += 1
            print(f"ÉCHEC livraison clé={msg.key()} : {err}", file=sys.stderr)

    df = pd.read_csv(CSV_PATH, nrows=limit)
    with open(LABELS_PATH, "w", encoding="utf-8") as fl:
        fl.write("transaction_id,isFraud,isFlaggedFraud\n")
        for numero, row in enumerate(df.to_dict(orient="records"), start=1):
            message = construire_message(row, numero)
            # Labels gardés à part, jamais publiés dans le topic.
            fl.write(f"{message['transaction_id']},"
                     f"{row.get('isFraud', '')},{row.get('isFlaggedFraud', '')}\n")

            if validateur is not None:
                erreurs = list(validateur.iter_errors(message))
                if erreurs:
                    rejetes += 1
                    print(f"Ligne {numero} rejetée (schéma) : "
                          f"{erreurs[0].message}", file=sys.stderr)
                    continue

            if dry_run:
                print(json.dumps(message, ensure_ascii=False))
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
                        producer.poll(1)  # file pleine : laisser partir
                producer.poll(0)
                time.sleep(DELAY)
            envoyes += 1

    if producer is not None:
        reste = producer.flush(10)
        if reste:
            print(f"{reste} message(s) non livré(s) après flush.",
                  file=sys.stderr)
    print(f"Terminé : {envoyes} publié(s), {rejetes} rejeté(s) par le schéma, "
          f"{echecs} échec(s) de livraison.")
    return 0 if rejetes == 0 and echecs == 0 else 1


if __name__ == "__main__":
    raise SystemExit(main())
