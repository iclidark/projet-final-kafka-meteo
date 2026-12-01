from datetime import datetime, timezone

import pytest
from app.commun import valider_mesure


def test_mesure_valide():
    m = valider_mesure({"station": "paris", "time": "2026-11-30T12:00:00Z",
                       "temperature": 10.1, "vent": 5})
    assert m["temperature"] == 10.1
    assert m["time"] == "2026-11-30T12:00:00+00:00"


def test_temperature_invalide():
    with pytest.raises(ValueError, match="hors plage"):
        valider_mesure({"station": "paris", "time": "2026-11-30T12:00:00Z",
                       "temperature": 200, "vent": 10})


def test_vent_manquant():
    with pytest.raises(ValueError, match="absent"):
        valider_mesure({"station": "paris", "time": "2026-11-30T12:00:00Z",
                       "temperature": 10})
