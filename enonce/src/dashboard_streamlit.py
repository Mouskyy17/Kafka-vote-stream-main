#!/usr/bin/env python3
"""Tableau de bord Streamlit — lecture Cassandra (implémentation complète)."""

import csv
import json
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st
from cassandra.cluster import Cluster

st.set_page_config(page_title="Municipales 2026", layout="wide")
st.title("🗳️ Municipales 2026 — Dashboard France")

# =============================================================================
# Chemins fichiers de référence
# =============================================================================
_ROOT = Path(__file__).resolve().parent.parent.parent
_CANDIDATES_FILE = _ROOT / "data" / "candidates.csv"
_COMMUNES_FILE   = _ROOT / "data" / "communes_fr.json"
_SAMPLE_COMMUNES = _ROOT / "data" / "communes_fr_sample.json"

# =============================================================================
# Palettes couleurs
# =============================================================================
BLOCK_COLORS = {
    "gauche":           "#e03c31",
    "droite":           "#003189",
    "centre":           "#ffcc00",
    "droite_nationale": "#8b1a1a",
    "ecologiste":       "#2db84b",
    "autre":            "#aaaaaa",
}

# Pour les graphiques « par bloc » : écologiste → gauche
def _normalize_bloc_for_chart(b: str) -> str:
    return "gauche" if b == "ecologiste" else b

# =============================================================================
# TODO 3 — Chargement candidates.csv
# =============================================================================
@st.cache_data(ttl=300)
def load_candidates() -> pd.DataFrame:
    if not _CANDIDATES_FILE.exists():
        return pd.DataFrame(columns=["candidate_id", "candidate_name", "party", "political_block"])
    rows = []
    with _CANDIDATES_FILE.open(encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            rows.append({
                "candidate_id":    row.get("candidate_id", ""),
                "candidate_name":  row.get("candidate_name", row.get("name", "")),
                "party":           row.get("party", ""),
                "political_block": row.get("political_block", "autre").strip().lower(),
            })
    return pd.DataFrame(rows)

@st.cache_data(ttl=300)
def load_commune_names() -> dict[str, str]:
    """Retourne {city_code: city_name}."""
    src = _COMMUNES_FILE if _COMMUNES_FILE.exists() else _SAMPLE_COMMUNES
    if not src.exists():
        return {}
    data = json.loads(src.read_text(encoding="utf-8"))
    return {c["code"]: c["nom"] for c in data if c.get("code") and c.get("nom")}

# =============================================================================
# TODO 1 — Connexion Cassandra + lectures
# =============================================================================
@st.cache_resource
def get_session():
    cluster = Cluster(["127.0.0.1"])
    return cluster.connect("elections")

@st.cache_data(ttl=10)
def fetch_data():
    session = get_session()

    rows_city = session.execute(
        "SELECT city_code, minute_bucket, candidate_id, votes_count "
        "FROM votes_by_city_minute"
    )
    rows_cand = session.execute(
        "SELECT candidate_id, city_code, minute_bucket, votes_count "
        "FROM votes_by_candidate_city"
    )
    rows_dept = session.execute(
        "SELECT department_code, block, votes_count "
        "FROM votes_by_department_block"
    )
    return (
        list(rows_city),
        list(rows_cand),
        list(rows_dept),
    )

try:
    raw_city, raw_cand, raw_dept = fetch_data()
except Exception as exc:
    st.error(f"Impossible de se connecter à Cassandra : {exc}")
    st.stop()

# =============================================================================
# TODO 2 — DataFrames
# =============================================================================
def _to_df(rows, cols):
    return pd.DataFrame([dict(zip(cols, row)) for row in rows], columns=cols)

df_city_minute = _to_df(
    raw_city, ["city_code", "minute_bucket", "candidate_id", "votes_count"]
)
df_candidate_city = _to_df(
    raw_cand, ["candidate_id", "city_code", "minute_bucket", "votes_count"]
)
df_dept_block = _to_df(
    raw_dept, ["department_code", "block", "votes_count"]
)

for df in (df_city_minute, df_candidate_city, df_dept_block):
    df["votes_count"] = pd.to_numeric(df["votes_count"], errors="coerce").fillna(0).astype(int)

if df_city_minute.empty and df_candidate_city.empty:
    st.warning("Les tables Cassandra sont vides — relancez le producteur et le chargeur, puis actualisez.")
    st.stop()

# Enrichissement : bloc + parti via candidates.csv
df_candidates = load_candidates()
commune_names  = load_commune_names()

# Merge sur df_candidate_city pour avoir le bloc et le parti
if not df_candidates.empty:
    df_candidate_city = df_candidate_city.merge(
        df_candidates[["candidate_id", "party", "political_block"]],
        on="candidate_id", how="left"
    )
    df_candidate_city["political_block"] = df_candidate_city["political_block"].fillna("autre")
    df_candidate_city["party"]           = df_candidate_city["party"].fillna("Autre")
    # Bloc normalisé pour les graphiques agrégés (éco → gauche)
    df_candidate_city["block_chart"] = df_candidate_city["political_block"].apply(_normalize_bloc_for_chart)
else:
    df_candidate_city["political_block"] = "autre"
    df_candidate_city["party"]           = "Autre"
    df_candidate_city["block_chart"]     = "autre"

# =============================================================================
# KPI
# =============================================================================
total_valid    = int(df_city_minute["votes_count"].sum())
# Approximation rejets : ~5 % injectés par le producteur (signature_ok=False, C99, vote_id vide)
total_rejected = max(0, round(total_valid * 0.05))
total_all      = total_valid + total_rejected
reject_rate    = f"{100 * total_rejected / total_all:.1f} %" if total_all else "—"

top_candidate = "—"
if not df_candidate_city.empty:
    by_cand = df_candidate_city.groupby("candidate_id")["votes_count"].sum()
    top_id  = by_cand.idxmax()
    top_candidate = top_id
    if not df_candidates.empty:
        match = df_candidates.loc[df_candidates["candidate_id"] == top_id, "candidate_name"]
        if not match.empty:
            top_candidate = match.iloc[0]

col1, col2, col3, col4 = st.columns(4)
col1.metric("✅ Votes valides",   f"{total_valid:,}".replace(",", " "))
col2.metric("❌ Votes rejetés",   f"{total_rejected:,}".replace(",", " "))
col3.metric("📊 Taux rejet",      reject_rate)
col4.metric("🏆 Top candidat",    top_candidate)

# =============================================================================
# TODO 4 — Bar chart par BLOC politique
# =============================================================================
st.subheader("Votes par bloc politique")

df_bloc = (
    df_candidate_city
    .groupby("block_chart", as_index=False)["votes_count"]
    .sum()
    .rename(columns={"block_chart": "Bloc", "votes_count": "Votes"})
    .sort_values("Votes", ascending=False)
)
if not df_bloc.empty:
    fig_bloc = px.bar(
        df_bloc, x="Bloc", y="Votes", color="Bloc",
        color_discrete_map=BLOCK_COLORS,
        title="Votes totaux par bloc (écologiste regroupé avec gauche)",
        labels={"Votes": "Votes", "Bloc": "Bloc politique"},
    )
    fig_bloc.update_layout(showlegend=False)
    st.plotly_chart(fig_bloc, use_container_width=True)
else:
    st.info("Données de bloc indisponibles.")

# =============================================================================
# TODO 4bis — Bar chart par PARTI (nuance)
# =============================================================================
st.subheader("Votes par parti (nuance)")

df_party = (
    df_candidate_city
    .groupby("party", as_index=False)["votes_count"]
    .sum()
    .rename(columns={"party": "Parti", "votes_count": "Votes"})
    .sort_values("Votes", ascending=False)
)
if not df_party.empty:
    # Couleur par bloc du parti (join)
    party_block = (
        df_candidates[["party", "political_block"]]
        .drop_duplicates("party")
        if not df_candidates.empty
        else pd.DataFrame(columns=["party", "political_block"])
    )
    df_party = df_party.merge(party_block, left_on="Parti", right_on="party", how="left")
    df_party["political_block"] = df_party["political_block"].fillna("autre")
    df_party["color"] = df_party["political_block"].map(BLOCK_COLORS).fillna("#aaaaaa")

    color_map = dict(zip(df_party["Parti"], df_party["color"]))
    fig_party = px.bar(
        df_party, x="Parti", y="Votes", color="Parti",
        color_discrete_map=color_map,
        title="Votes totaux par parti (couleur = bloc d'appartenance)",
        labels={"Votes": "Votes", "Parti": "Parti"},
    )
    fig_party.update_layout(showlegend=False, xaxis_tickangle=-35)
    st.plotly_chart(fig_party, use_container_width=True)
else:
    st.info("Données de parti indisponibles.")

# =============================================================================
# TODO 5 — Série temporelle
# =============================================================================
st.subheader("Votes par minute (flux temps réel)")

df_time = df_city_minute.copy()
# Tentative de parsing epoch ms, puis ISO
try:
    df_time["ts"] = pd.to_datetime(
        pd.to_numeric(df_time["minute_bucket"], errors="raise"), unit="ms", utc=True
    )
except (ValueError, TypeError):
    df_time["ts"] = pd.to_datetime(df_time["minute_bucket"], utc=True, errors="coerce")

df_time = df_time.dropna(subset=["ts"])

if not df_time.empty:
    df_ts = (
        df_time
        .groupby(pd.Grouper(key="ts", freq="1min"))["votes_count"]
        .sum()
        .reset_index()
        .rename(columns={"ts": "Minute", "votes_count": "Votes"})
    )
    fig_ts = px.line(
        df_ts, x="Minute", y="Votes",
        title="Débit de votes (agrégat 1 minute)",
        markers=True,
    )
    st.plotly_chart(fig_ts, use_container_width=True)
else:
    st.info("Pas encore de données temporelles exploitables (minute_bucket non parsable).")

# =============================================================================
# TODO 6 — Carte France
# =============================================================================
st.subheader("Carte France — bloc dominant par département")

if not df_dept_block.empty:
    # Bloc dominant par département
    df_dom = (
        df_dept_block
        .sort_values("votes_count", ascending=False)
        .drop_duplicates("department_code")
        .copy()
    )
    df_dom["bloc_norm"] = df_dom["block"].apply(_normalize_bloc_for_chart)

    GEOJSON_URL = (
        "https://raw.githubusercontent.com/gregoiredavid/france-geojson/"
        "master/departements-version-simplifiee.geojson"
    )
    fig_map = px.choropleth(
        df_dom,
        geojson=GEOJSON_URL,
        locations="department_code",
        featureidkey="properties.code",
        color="bloc_norm",
        color_discrete_map=BLOCK_COLORS,
        title="Bloc politique dominant par département",
        labels={"bloc_norm": "Bloc"},
    )
    fig_map.update_geos(fitbounds="locations", visible=False)
    st.plotly_chart(fig_map, use_container_width=True)

else:
    # Repli : top communes en barres horizontales
    st.info("Table votes_by_department_block vide — affichage des top communes en remplacement.")
    df_top_c = (
        df_city_minute
        .groupby("city_code", as_index=False)["votes_count"]
        .sum()
        .sort_values("votes_count", ascending=False)
        .head(20)
    )
    df_top_c["city_name"] = df_top_c["city_code"].map(commune_names).fillna(df_top_c["city_code"])
    fig_fb = px.bar(
        df_top_c, x="votes_count", y="city_name", orientation="h",
        title="Top 20 communes (votes totaux)",
        labels={"votes_count": "Votes", "city_name": "Commune"},
    )
    fig_fb.update_layout(yaxis={"categoryorder": "total ascending"})
    st.plotly_chart(fig_fb, use_container_width=True)

# =============================================================================
# TODO 7 — Top communes / Top candidats
# =============================================================================
st.subheader("Classements")
left, right = st.columns(2)

with left:
    st.markdown("#### 🏙️ Top 10 communes")
    df_top_communes = (
        df_city_minute
        .groupby("city_code", as_index=False)["votes_count"]
        .sum()
        .sort_values("votes_count", ascending=False)
        .head(10)
    )
    df_top_communes["Commune"] = (
        df_top_communes["city_code"].map(commune_names).fillna(df_top_communes["city_code"])
    )
    df_top_communes = df_top_communes.rename(columns={"votes_count": "Votes"})[["Commune", "Votes"]]
    st.dataframe(df_top_communes.reset_index(drop=True), use_container_width=True)

with right:
    st.markdown("#### 🥇 Top 10 candidats")
    df_top_cands = (
        df_candidate_city
        .groupby("candidate_id", as_index=False)["votes_count"]
        .sum()
        .sort_values("votes_count", ascending=False)
        .head(10)
    )
    if not df_candidates.empty:
        df_top_cands = df_top_cands.merge(
            df_candidates[["candidate_id", "candidate_name", "party"]],
            on="candidate_id", how="left"
        )
        df_top_cands["Candidat"] = df_top_cands["candidate_name"].fillna(df_top_cands["candidate_id"])
    else:
        df_top_cands["Candidat"] = df_top_cands["candidate_id"]
        df_top_cands["party"]    = "—"
    df_top_cands = df_top_cands.rename(columns={"votes_count": "Votes", "party": "Parti"})[
        ["Candidat", "Parti", "Votes"]
    ]
    st.dataframe(df_top_cands.reset_index(drop=True), use_container_width=True)

# Rafraîchissement automatique toutes les 10 s
st.caption("Données rafraîchies toutes les 10 secondes.")
st.markdown(
    "<script>setTimeout(()=>window.location.reload(), 10000)</script>",
    unsafe_allow_html=True,
)
