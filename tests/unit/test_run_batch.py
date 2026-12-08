"""Tests du script d'enchainement (src/batch/run_batch.py)."""
import pytest

from src.batch import run_batch as rb


def test_ordre_du_pipeline_toujours_respecte():
    steps = [s for s, _ in rb.build_commands(["export", "silver", "bronze"], [2025], None)]
    assert steps == ["bronze", "silver", "export"]


def test_annees_et_mois_transmis_aux_bonnes_etapes():
    cmds = dict(rb.build_commands(rb.STEPS, [2025], [12]))
    assert cmds["silver"][-4:] == ["--years", "2025", "--months", "12"]
    assert "--months" not in cmds["quality"] and "--years" in cmds["quality"]
    assert "--years" not in cmds["gold"] and "--years" not in cmds["export"]


def test_etape_inconnue_refusee():
    with pytest.raises(ValueError):
        rb.build_commands(["bronze", "platinum"], [2025], None)


def test_years_obligatoire_pour_les_etapes_lourdes():
    with pytest.raises(SystemExit):
        rb.main(["--steps", "silver"])


def test_dry_run_ne_lance_rien(capsys):
    assert rb.main(["--years", "2025", "--months", "12", "--dry-run"]) == 0
    assert "[PLAN ] bronze" in capsys.readouterr().out
