"""COULISSES - Gouvernance et RGPD (fiche, section 5) : exigences et etat de mise en oeuvre."""
from __future__ import annotations

import html

import pandas as pd
import streamlit as st

from src.portal.style import badge, card, kpi, page_header, space

page_header("Gouvernance & sécurité", "Section 5 de la fiche : traçabilité, accès, conservation, documentation, RGPD",
            rotate=160)

# Etat tenu a jour par l'equipe (Conforme / Partiel / A faire)
REQUIREMENTS = [
    ("Aucune donnée personnelle de passagers", "Conforme",
     "BTS ne contient que des données opérationnelles de vols.", "Toutes"),
    ("Traçabilité", "Partiel",
     "Batch : empreinte SHA-256 de chaque ZIP, colonnes _ingestion_ts, _source_file, _source_sha256 en Bronze, "
     "historique Delta, lignage dans le catalogue. Streaming : horodatage d'ingestion seulement.",
     "Samia (batch) · Hajar (flux)"),
    ("Contrôle d'accès", "Partiel",
     "Secrets dans des fichiers .env non versionnés, portail en lecture seule. Reste à faire : rôles PostgreSQL "
     "distincts (lecture seule pour Superset, Grafana, portail) et rôles Superset.", "Commun"),
    ("Conservation", "À faire",
     "Suppression des données brutes OpenSky après 30 jours à implémenter ; durée de conservation du batch "
     "à documenter.", "Hajar · Commun"),
    ("Documentation et catalogue léger", "Conforme",
     "Catalogue des tables, schéma Silver, inventaire des fichiers BTS, rapports qualité.", "Samia"),
    ("Minimisation des colonnes", "Conforme", "La table Silver garde 52 colonnes utiles sur 109.", "Samia"),
    ("Pseudonymisation de l'immatriculation", "Partiel",
     "Silver : SHA-256 avec clé secrète PSEUDO_KEY. Bronze, copie brute, garde l'immatriculation en clair "
     "(choix à justifier ou à restreindre).", "Samia"),
    ("OpenSky : seulement les vols commerciaux", "À faire",
     "Le flux filtre les avions sans indicatif, pas encore les avions privés.", "Hajar"),
    ("Identifiants API dans des variables d'environnement", "Partiel",
     "Batch et ML : conformes. Streaming : identifiants encore écrits dans le code.", "Hajar"),
]

counts = pd.Series([r[1] for r in REQUIREMENTS]).value_counts()
c1, c2, c3 = st.columns(3)
with c1:
    kpi("Conformes", str(counts.get("Conforme", 0)), f"sur {len(REQUIREMENTS)} exigences")
with c2:
    kpi("Partiellement", str(counts.get("Partiel", 0)), "en cours")
with c3:
    kpi("À faire", str(counts.get("À faire", 0)), "actions restantes")

space()
st.subheader("Exigences de la fiche et état")
KIND = {"Conforme": "ok", "Partiel": "warn", "À faire": "todo"}
rows_html = "".join(
    f"<tr><td><b>{html.escape(r[0])}</b></td><td>{badge(r[1], KIND[r[1]])}</td>"
    f"<td>{html.escape(r[2])}</td><td>{html.escape(r[3])}</td></tr>" for r in REQUIREMENTS)
st.markdown('<table class="fd-table"><thead><tr><th style="width:24%">Exigence</th><th style="width:10%">État</th>'
            '<th>Mise en œuvre</th><th style="width:16%">Responsable</th></tr></thead>'
            f"<tbody>{rows_html}</tbody></table>", unsafe_allow_html=True)

space()
st.subheader("Sécurité de l'environnement")
a, b, c = st.columns(3)
with a:
    card("Secrets", items=["Mots de passe et clés dans .env, jamais dans Git",
                           "Seuls les fichiers .env.example sont versionnés"], badge="En place", badge_kind="ok")
with b:
    card("Pseudonymisation", items=["Immatriculation → empreinte SHA-256 salée",
                                    "Clé PSEUDO_KEY partagée en privé, hors Git"], badge="En place", badge_kind="ok")
with c:
    card("Accès aux données", items=["Portail : connexion PostgreSQL en lecture seule",
                                     "Un compte par outil : à mettre en place"], badge="Partiel", badge_kind="warn")
st.caption("État mis à jour par l'équipe à chaque évolution (fichier src/portal/views/gouvernance.py).")
