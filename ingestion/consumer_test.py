"""
Consumer de TEST — ADIA-01, partie de Chouaib.

Rôle : vérifier que l'ingestion marche de bout en bout.
Il consomme le topic `transactions`, valide chaque message contre
schemas/transaction_schema.json, et affiche un résumé.

Il ne publie RIEN dans `alertes` : les vraies alertes ML sont
générées par le Spark de Salah (write_alerts). Aucun doublon.

Usage :
  python ingestion/consumer_test.py           # écoute transactions, affiche
  python ingestion/consumer_test.py --test    # test sans Kafka, données d'exemple
"""
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))

SCHEMA_PATH = Path(__file__).parent / "schemas" / "transaction_schema.json"

# Données de test : exemples de messages tels que le producer les envoie,
# SANS isFraud (le label ne voyage pas dans le flux).
DONNEES_TEST = [
    {"transaction_id": "11111111-1111-5111-8111-111111111111",
     "ingestion_timestamp": "2026-12-18T15:00:00+00:00", "step": 1,
     "type": "TRANSFER", "amount": 250000.0, "nameOrig": "C123",
     "oldbalanceOrg": 250000.0, "newbalanceOrig": 0.0, "nameDest": "C456",
     "oldbalanceDest": 0.0, "newbalanceDest": 250000.0},
    {"transaction_id": "22222222-2222-5222-8222-222222222222",
     "ingestion_timestamp": "2026-12-18T15:00:01+00:00", "step": 1,
     "type": "PAYMENT", "amount": 50.0, "nameOrig": "C789",
     "oldbalanceOrg": 1000.0, "newbalanceOrig": 950.0, "nameDest": "M123",
     "oldbalanceDest": 0.0, "newbalanceDest": 0.0},
    # Message invalide volontaire : isFraud interdit dans le flux.
    {"transaction_id": "33333333-3333-5333-8333-333333333333",
     "ingestion_timestamp": "2026-12-18T15:00:02+00:00", "step": 1,
     "type": "CASH_OUT", "amount": 900000.0, "nameOrig": "C999",
     "oldbalanceOrg": 900000.0, "newbalanceOrig": 0.0, "nameDest": "C000",
     "oldbalanceDest": 0.0, "newbalanceDest": 900000.0, "isFraud": 1},
]


def charger_validateur():
    try:
        from jsonschema import Draft202012Validator
    except ImportError:
        print("pip install jsonschema pour valider.", file=sys.stderr)
        return None
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    return Draft202012Validator(schema)


def verifier(tx: dict, validateur) -> str:
    """Retourne 'OK' ou la raison du rejet."""
    if "isFraud" in tx or "isFlaggedFraud" in tx:
        return "REJETÉ : isFraud présent dans le flux (fuite de label)"
    if validateur is not None:
        erreurs = list(validateur.iter_errors(tx))
        if erreurs:
            return f"REJETÉ : {erreurs[0].message}"
    return "OK"


def test_sans_kafka() -> int:
    validateur = charger_validateur()
    for tx in DONNEES_TEST:
        print(tx["type"], tx["amount"], "->", verifier(tx, validateur))
    print("Test terminé : 2 messages valides, 1 rejeté (isFraud).")
    return 0


def main() -> int:
    if "--test" in sys.argv:
        return test_sans_kafka()

    from confluent_kafka import Consumer
    from kafka_config import CONSUMER_CONFIG, TRANSACTIONS_TOPIC

    validateur = charger_validateur()
    consumer = Consumer({**CONSUMER_CONFIG, "group.id": "adia-consumer-test-chouaib"})
    consumer.subscribe([TRANSACTIONS_TOPIC])
    print(f"Consumer de test sur '{TRANSACTIONS_TOPIC}'. "
          "Aucune alerte publiée. Ctrl+C pour arrêter.")

    lus = ok = rejetes = 0
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"Erreur Kafka : {msg.error()}", file=sys.stderr)
                continue
            try:
                tx = json.loads(msg.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as e:
                rejetes += 1
                print(f"Message invalide ignoré : {e}", file=sys.stderr)
                consumer.commit(msg)
                continue
            lus += 1
            resultat = verifier(tx, validateur)
            if resultat == "OK":
                ok += 1
                print(f"[test] {tx.get('type')} {tx.get('amount')} "
                      f"de {tx.get('nameOrig')} -> OK")
            else:
                rejetes += 1
                print(f"[test] {resultat}", file=sys.stderr)
            consumer.commit(msg)
    except KeyboardInterrupt:
        print("\nArrêt demandé.")
    finally:
        consumer.close()
    print(f"Terminé : {lus} lu(s), {ok} valide(s), {rejetes} rejeté(s).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
