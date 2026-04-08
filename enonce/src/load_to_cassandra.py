#!/usr/bin/env python3
"""Chargeur des agrégats Kafka vers Cassandra (implémentation complète)."""

import json
import re

from cassandra.cluster import Cluster
from confluent_kafka import Consumer

BOOTSTRAP = "localhost:9092"
TOPIC = "vote_agg_city_minute"
GROUP_ID = "agg-cassandra-loader"

CASSANDRA_HOSTS = ["127.0.0.1"]
KEYSPACE = "elections"

# Regex pour extraire code INSEE (5 chiffres) et candidat (C suivi de chiffres)
# depuis la clé Kafka quand les champs JSON sont absents.
_RE_CITY = re.compile(r"\b(\d{5})\b")
_RE_CAND = re.compile(r"\b(C\d+)\b", re.IGNORECASE)


def _get(row: dict, *keys, default=""):
    """Retourne la première valeur non vide parmi les clés tentées (maj + min)."""
    for k in keys:
        for variant in (k, k.upper(), k.lower()):
            v = row.get(variant)
            if v is not None and str(v).strip() != "":
                return v
    return default


def main() -> None:
    # =========================================================================
    # TODO 1 — Connexion Cassandra + requêtes préparées
    # =========================================================================
    cluster = Cluster(CASSANDRA_HOSTS)
    session = cluster.connect(KEYSPACE)

    stmt_city = session.prepare(
        "INSERT INTO votes_by_city_minute "
        "(city_code, minute_bucket, candidate_id, votes_count) "
        "VALUES (?, ?, ?, ?)"
    )
    stmt_cand = session.prepare(
        "INSERT INTO votes_by_candidate_city "
        "(candidate_id, city_code, minute_bucket, votes_count) "
        "VALUES (?, ?, ?, ?)"
    )
    stmt_dept = session.prepare(
        "INSERT INTO votes_by_department_block "
        "(department_code, block, votes_count) "
        "VALUES (?, ?, ?)"
    )

    # =========================================================================
    # TODO 2 — Abonnement aux topics Kafka
    # =========================================================================
    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": GROUP_ID,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([
        "vote_agg_city_minute",
        "VOTE_COUNT_BY_CITY_MINUTE",
        "VOTE_COUNT_BY_DEPT_BLOCK",
    ])
    print("Chargeur Cassandra démarré…")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Erreur consumer:", msg.error())
            continue

        try:
            row = json.loads(msg.value().decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            print(f"[WARN] Message non parsable ignoré : {exc}")
            continue

        topic = msg.topic()

        # =====================================================================
        # TODO 3 — Mapping + TODO 4 — INSERT
        # =====================================================================

        if topic == "VOTE_COUNT_BY_DEPT_BLOCK":
            # --- Branche A : agrégat département × bloc ---
            department = str(_get(
                row,
                "DEPARTMENT_CODE_V", "department_code_v",
                "DEPARTMENT_CODE",   "department_code",
            ))
            block = str(_get(
                row,
                "BLOCK_V",          "block_v",
                "CANDIDATE_BLOCK",  "candidate_block",
                default="autre",
            )) or "autre"
            votes = int(_get(row, "TOTAL_VOTES", "total_votes", default=0) or 0)

            if department:
                session.execute(stmt_dept, (department, block, votes))
                print(f"[dept_block] dept={department} bloc={block} votes={votes}")
            else:
                print(f"[WARN] department_code manquant, ligne ignorée : {row}")

        else:
            # --- Branche B : agrégat ville × minute ---
            city = str(_get(
                row,
                "CITY_CODE_V", "city_code_v",
                "CITY_CODE",   "city_code",
            ))
            cand = str(_get(
                row,
                "CANDIDATE_ID_V", "candidate_id_v",
                "CANDIDATE_ID",   "candidate_id",
            ))

            # Fallback : extraire depuis la clé Kafka (bytes)
            if not city or not cand:
                raw_key = (msg.key() or b"").decode("utf-8", errors="ignore")
                if not city:
                    m = _RE_CITY.search(raw_key)
                    if m:
                        city = m.group(1)
                if not cand:
                    m = _RE_CAND.search(raw_key)
                    if m:
                        cand = m.group(1).upper()

            # minute_bucket : epoch ms → str ISO ou str brut
            raw_min = _get(row, "WINDOWSTART", "WINDOW_START", "window_start", "minute_bucket")
            minute_key = str(raw_min) if raw_min != "" else "0"

            votes = int(_get(row, "VOTES_IN_MINUTE", "votes_in_minute", default=0) or 0)

            if city and cand:
                session.execute(stmt_city, (city, minute_key, cand, votes))
                session.execute(stmt_cand, (cand, city, minute_key, votes))
                print(f"[city_minute] city={city} cand={cand} min={minute_key} votes={votes}")
            else:
                print(f"[WARN] city ou candidate_id manquant, ligne ignorée : {row}")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        print("\nArrêt chargeur Cassandra")
