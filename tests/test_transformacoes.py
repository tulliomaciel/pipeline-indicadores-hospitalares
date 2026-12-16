from datetime import date
from decimal import Decimal

import pytest

from pipeline.silver import normalize_record


def valid_record() -> dict[str, object]:
    return {
        "ANO_CMPT": "2024",
        "MES_CMPT": "01",
        "N_AIH": "5300000000001",
        "MUNIC_MOV": "530010",
        "CNES": "0010456",
        "DT_INTER": "20240102",
        "DT_SAIDA": "20240105",
        "DIAS_PERM": "3",
        "MORTE": "0",
        "VAL_TOT": "1234.56",
    }


def test_normaliza_campos_principais():
    row = normalize_record(valid_record(), "202401", "a" * 64)
    assert row[0] == "202401"
    assert row[1] == "5300000000001"
    assert row[4] == date(2024, 1, 2)
    assert row[6] == 3
    assert row[7] is False
    assert row[8] == Decimal("1234.56")


def test_rejeita_competencia_divergente():
    with pytest.raises(ValueError, match="difere do arquivo"):
        normalize_record(valid_record(), "202402", "a" * 64)


def test_rejeita_aih_sem_identificador():
    record = valid_record()
    record["N_AIH"] = ""
    with pytest.raises(ValueError, match="sem N_AIH"):
        normalize_record(record, "202401", "a" * 64)

