#!/usr/bin/env python3
"""Producteur Kafka — topic vote_events_raw (implémentation à compléter selon les repères TODO)."""

import csv
import json
import os
import time
import random
import uuid
import datetime as dt
from pathlib import Path

from confluent_kafka import Producer

BOOTSTRAP = "localhost:9092"
TOPIC = "vote_events_raw"
_ROOT = Path(__file__).resolve().parent.parent.parent
COMMUNES_FILE = _ROOT / "data" / "communes_fr.json"
SAMPLE_COMMUNES = _ROOT / "data" / "communes_fr_sample.json"
CANDIDATES_FILE = _ROOT / "data" / "candidates.csv"
MAX_MESSAGES = int(os.getenv("MAX_MESSAGES", "0"))  # <=0: infinite live stream
START_DELAY_MS = float(os.getenv("START_DELAY_MS", "20"))

# Taux d'événements invalides (rejets) : entre 3 % et 8 %
_REJECT_RATE = 0.05

# Cache candidats chargé une seule fois
_CANDIDATES: list[dict] | None = None


def load_communes() -> list[dict]:
    """
    TODO 0 — Charger les communes

    1) Priorité à COMMUNES_FILE ; fallback sur SAMPLE_COMMUNES.
    2) Lecture UTF-8 + json.loads.
    3) Filtrage : conserver uniquement les dicts avec code et nom non vides.
    4) Erreur explicite si la liste finale est vide.
    """
    source = COMMUNES_FILE if COMMUNES_FILE.exists() else SAMPLE_COMMUNES

    if not source.exists():
        raise RuntimeError(
            f"Aucun fichier de communes trouvé : ni {COMMUNES_FILE} ni {SAMPLE_COMMUNES}."
        )

    raw = source.read_text(encoding="utf-8")
    data = json.loads(raw)

    communes = [
        c for c in data
        if isinstance(c, dict) and c.get("code") and c.get("nom")
    ]

    if not communes:
        raise RuntimeError(
            f"Le fichier {source} ne contient aucune commune valide (code + nom requis)."
        )

    print(f"[communes] {len(communes)} communes chargées depuis {source.name}")
    return communes


def _load_candidates() -> list[dict]:
    """Charge candidates.csv une seule fois et met en cache."""
    global _CANDIDATES
    if _CANDIDATES is not None:
        return _CANDIDATES

    if not CANDIDATES_FILE.exists():
        # Fallback : liste minimale pour que le code tourne sans le CSV
        _CANDIDATES = [
            {"candidate_id": "C01", "candidate_name": "Alice Martin",  "party": "Parti A", "political_block": "gauche"},
            {"candidate_id": "C02", "candidate_name": "Bruno Leroy",   "party": "Parti B", "political_block": "droite"},
            {"candidate_id": "C03", "candidate_name": "Claire Dupont", "party": "Parti C", "political_block": "centre"},
            {"candidate_id": "C04", "candidate_name": "David Morel",   "party": "Parti D", "political_block": "ecologiste"},
        ]
        print("[candidats] Fichier CSV absent — utilisation des candidats de fallback.")
        return _CANDIDATES

    with CANDIDATES_FILE.open(encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        _CANDIDATES = [row for row in reader if row.get("candidate_id")]

    if not _CANDIDATES:
        raise RuntimeError(f"Aucun candidat valide dans {CANDIDATES_FILE}.")

    print(f"[candidats] {len(_CANDIDATES)} candidats chargés depuis {CANDIDATES_FILE.name}")
    return _CANDIDATES


# ---------------------------------------------------------------------------
# TODO 5 (avancé) — Distribution non uniforme par département
# ---------------------------------------------------------------------------
# Poids simplifiés : pondération par bloc selon le département.
# La clé "00" sert de fallback universel.
_DEPT_BLOCK_WEIGHTS: dict[str, dict[str, float]] = {
    "00":  {"gauche": 0.25, "droite": 0.25, "centre": 0.25, "ecologiste": 0.15, "autre": 0.10},
    # Quelques départements avec profil politique marqué (exemples illustratifs)
    "13":  {"gauche": 0.30, "droite": 0.28, "centre": 0.20, "ecologiste": 0.12, "autre": 0.10},
    "75":  {"gauche": 0.35, "droite": 0.20, "centre": 0.22, "ecologiste": 0.18, "autre": 0.05},
    "93":  {"gauche": 0.42, "droite": 0.15, "centre": 0.18, "ecologiste": 0.15, "autre": 0.10},
    "06":  {"gauche": 0.18, "droite": 0.38, "centre": 0.22, "ecologiste": 0.10, "autre": 0.12},
    "69":  {"gauche": 0.28, "droite": 0.25, "centre": 0.25, "ecologiste": 0.17, "autre": 0.05},
    "44":  {"gauche": 0.30, "droite": 0.20, "centre": 0.25, "ecologiste": 0.20, "autre": 0.05},
    "67":  {"gauche": 0.22, "droite": 0.30, "centre": 0.28, "ecologiste": 0.15, "autre": 0.05},
}

# Normalisation bloc : certains CSV utilisent des variantes orthographiques
_BLOCK_ALIASES: dict[str, str] = {
    "left":         "gauche",
    "right":        "droite",
    "green":        "ecologiste",
    "ecology":      "ecologiste",
    "écologiste":   "ecologiste",
    "center":       "centre",
    "liberal":      "centre",
}


def _normalize_block(raw: str) -> str:
    key = raw.strip().lower()
    return _BLOCK_ALIASES.get(key, key)


def _pick_candidate_for_dept(dept_code: str, candidates: list[dict]) -> dict:
    """
    TODO 5 — Tire un candidat en respectant la distribution politique du département.
    Fallback sur tirage uniforme si aucun candidat du bloc ciblé n'existe.
    """
    weights_map = _DEPT_BLOCK_WEIGHTS.get(dept_code, _DEPT_BLOCK_WEIGHTS["00"])
    blocks = list(weights_map.keys())
    weights = list(weights_map.values())

    chosen_block = random.choices(blocks, weights=weights, k=1)[0]

    matching = [
        c for c in candidates
        if _normalize_block(c.get("political_block", "")) == chosen_block
    ]

    return random.choice(matching) if matching else random.choice(candidates)


def build_realtime_event(communes: list[dict], sent: int) -> dict:
    """
    TODO 4 — Événement JSON généré à la volée.
    """
    if not communes:
        raise RuntimeError("La liste de communes est vide — vérifiez load_communes().")

    candidates = _load_candidates()
    c = random.choice(communes)

    dept_code = str(c.get("codeDepartement", ""))
    region_code = str(c.get("codeRegion", ""))

    # TODO 5 — candidat pondéré par département
    candidate = _pick_candidate_for_dept(dept_code, candidates)

    now_z = dt.datetime.now(dt.UTC).isoformat().replace("+00:00", "Z")

    evt: dict = {
        "vote_id":            str(uuid.uuid4()),
        "election_id":        "muni_2026",
        "event_time":         now_z,
        "city_code":          str(c["code"]),
        "city_name":          str(c["nom"]),
        "department_code":    dept_code,
        "region_code":        region_code,
        "polling_station_id": f"PS_{random.randint(1, 50):03d}",
        "candidate_id":       candidate.get("candidate_id", "C01"),
        "candidate_name":     candidate.get("candidate_name", candidate.get("name", "")),
        "candidate_party":    candidate.get("party", ""),
        "candidate_block":    _normalize_block(candidate.get("political_block", "autre")),
        "channel":            random.choice(["booth", "booth", "booth", "mobile", "assist_terminal"]),
        "signature_ok":       True,
        "voter_hash":         uuid.uuid4().hex,
        "ingestion_ts":       now_z,
    }

    # Injection d'événements invalides (~5 % des cas) pour tester les métriques de rejet
    if random.random() < _REJECT_RATE:
        fault = random.choice(["bad_sig", "bad_candidate", "empty_vote_id"])
        if fault == "bad_sig":
            evt["signature_ok"] = False
        elif fault == "bad_candidate":
            evt["candidate_id"] = "C99"   # inconnu
        else:
            evt["vote_id"] = ""           # identifiant manquant

    return evt


def main() -> None:
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    sent = 0
    communes = load_communes()

    while True:
        evt = build_realtime_event(communes, sent)

        # TODO 1 — Clé Kafka : bytes UTF-8, stable par commune pour un partitionnement cohérent
        key: bytes = (evt.get("city_code") or "UNKNOWN").encode("utf-8")

        # TODO 2 — Valeur : JSON encodé en UTF-8 (ensure_ascii=False conserve les accents)
        value: bytes = json.dumps(evt, ensure_ascii=False).encode("utf-8")

        producer.produce(TOPIC, key=key, value=value)
        sent += 1

        # TODO 3 — Rythme : pause pour rendre le flux observable dans Kafka UI
        if START_DELAY_MS > 0:
            time.sleep(START_DELAY_MS / 1000.0)

        if MAX_MESSAGES > 0 and sent >= MAX_MESSAGES:
            break

    producer.flush()
    print(f"Envoyé {sent} message(s) sur {TOPIC} (flux temps réel)")


if __name__ == "__main__":
    main()
