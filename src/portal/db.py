"""Acces PostgreSQL du portail : LECTURE SEULE, identifiants lus dans l'environnement."""
from __future__ import annotations

import os

import pandas as pd
import psycopg2
import streamlit as st


def _connect():
    conn = psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"),
        port=int(os.getenv("PG_PORT", "5432")),
        dbname=os.getenv("PG_DB", "flightdelay"),
        user=os.environ["PG_USER"],
        password=os.environ["PG_PASSWORD"],
        connect_timeout=5,
    )
    conn.set_session(readonly=True, autocommit=True)  # aucune ecriture possible
    return conn


@st.cache_data(ttl=600, show_spinner=False)
def query(sql: str, params: tuple | None = None) -> pd.DataFrame:
    """Execute une requete SELECT parametree ; resultat garde 10 min en cache."""
    with _connect() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def query_live(sql: str, params: tuple | None = None) -> pd.DataFrame:
    """Meme chose SANS cache (donnees temps reel)."""
    with _connect() as conn, conn.cursor() as cur:
        cur.execute(sql, params)
        cols = [d[0] for d in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


@st.cache_data(ttl=60, show_spinner=False)
def table_exists(name: str) -> bool:
    """Vrai si la table public.<name> existe (les tables M2 / M3 peuvent manquer)."""
    df = query_live("SELECT to_regclass(%s) IS NOT NULL AS ok", (f"public.{name}",))
    return bool(df.iloc[0]["ok"])
