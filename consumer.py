import json, os, time
from datetime import datetime, timezone
import requests
from kafka import KafkaConsumer

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("TOPIC", "bp_fhir")
ES_URL = os.getenv("ES_URL", "http://elasticsearch:9200")
ES_INDEX = os.getenv("ES_INDEX", "bp_anomalies")
NORMAL_OUT = os.getenv("NORMAL_OUT", "/out")

# 1) On crée l'index Elasticsearch si absent (comme ça Kibana aura des données)
def ensure_index():
    r = requests.get(f"{ES_URL}/{ES_INDEX}")
    if r.status_code == 404:
        mapping = {
            "mappings": {
                "properties": {
                    "@timestamp": {"type": "date"},
                    "patient_id": {"type": "keyword"},
                    "systolic": {"type": "integer"},
                    "diastolic": {"type": "integer"},
                    "anomaly": {"type": "keyword"},
                    "severity": {"type": "keyword"},
                    "fhir": {"type": "object", "enabled": True},
                }
            }
        }
        requests.put(f"{ES_URL}/{ES_INDEX}", json=mapping).raise_for_status()

# 2) On extrait systolique/diastolique depuis le JSON FHIR Observation
def extract_bp(fhir_obs: dict):
    patient_ref = fhir_obs.get("subject", {}).get("reference", "Patient/UNKNOWN")
    patient_id = patient_ref.split("/")[-1]
    systolic = None
    diastolic = None

    for c in fhir_obs.get("component", []):
        codes = c.get("code", {}).get("coding", [])
        if not codes:
            continue
        code = codes[0].get("code")
        val = c.get("valueQuantity", {}).get("value")

        if code == "8480-6":       # LOINC systolique
            systolic = int(val)
        elif code == "8462-4":     # LOINC diastolique
            diastolic = int(val)

    return patient_id, systolic, diastolic

# 3) On applique les seuils du projet :
#    - systolique > 140 ou < 90
#    - diastolique > 90 ou < 60
def classify(s, d):
    s_abn = (s is not None) and (s > 140 or s < 90)
    d_abn = (d is not None) and (d > 90 or d < 60)

    if not (s_abn or d_abn):
        return "normal", "normal"

    types = []
    if s is not None and s > 140: types.append("hypertension_systolic")
    if s is not None and s < 90:  types.append("hypotension_systolic")
    if d is not None and d > 90:  types.append("hypertension_diastolic")
    if d is not None and d < 60:  types.append("hypotension_diastolic")

    anomaly = ",".join(types) if types else "abnormal"

    # Sévérité simple : "critical" si très extrême, sinon "follow_up"
    severe = (s is not None and (s >= 180 or s <= 80)) or (d is not None and (d >= 110 or d <= 50))
    severity = "critical" if severe else "follow_up"
    return anomaly, severity

# 4) Sauvegarde local des messages normaux dans normal_data/
def save_normal(patient_id, payload):
    os.makedirs(NORMAL_OUT, exist_ok=True)
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = os.path.join(NORMAL_OUT, f"{patient_id}_{ts}.json")
    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, indent=2)

# 5) Envoi d'un document dans Elasticsearch pour Kibana
def index_anomaly(doc):
    r = requests.post(f"{ES_URL}/{ES_INDEX}/_doc", json=doc)
    r.raise_for_status()

def main():
    ensure_index()

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        group_id="bp-consumer",
    )

    for msg in consumer:
        fhir = msg.value
        patient_id, s, d = extract_bp(fhir)
        anomaly, severity = classify(s, d)

        if anomaly == "normal":
            save_normal(patient_id, fhir)
            print("NORMAL -> saved", patient_id, s, d)
        else:
            doc = {
                "@timestamp": datetime.now(timezone.utc).isoformat(),
                "patient_id": patient_id,
                "systolic": s,
                "diastolic": d,
                "anomaly": anomaly,
                "severity": severity,
                "fhir": fhir,
            }
            index_anomaly(doc)
            print("ANOMALY -> indexed", patient_id, s, d, anomaly, severity)

        time.sleep(0.1)

if __name__ == "__main__":
    main()
