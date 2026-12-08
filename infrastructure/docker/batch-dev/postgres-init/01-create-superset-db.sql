-- Execute automatiquement au PREMIER demarrage de PostgreSQL (volume vide).
-- Base "flightdelay" : tables Gold exportees (creee par POSTGRES_DB).
-- Base "superset"    : configuration interne de Superset (utilisateurs, graphiques, dashboards).
CREATE DATABASE superset;
