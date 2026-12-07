from aiswatch.identity import is_tanker, match_identity
from aiswatch.labels import normalize_imo, valid_mmsi


def test_imo_checksum():
    assert normalize_imo('IMO 9074729') == '9074729'
    assert normalize_imo('9074728') is None
    assert normalize_imo('0000000') is None


def test_mmsi_range():
    assert valid_mmsi('219000000')
    assert not valid_mmsi('111000000')


def test_tanker_type():
    assert is_tanker('Tanker') and is_tanker('84')
    assert not is_tanker('Cargo')


def test_identity_tie_is_ambiguous():
    assert match_identity({'9074729': 3, '9176187': 3}, '219000000', {}, {})[1] == 'ambiguous_imo'


def test_identity_uses_dominant_imo():
    assert match_identity({'9074729': 5, '9176187': 1}, '219000000', {'9074729': 'V1'}, {}) == ('V1', 'imo', '9074729')
