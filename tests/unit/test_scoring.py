from app.scoring import compute_sjf_bonus


def test_sjf_bonus_uses_configured_threshold():
    assert compute_sjf_bonus(1000, "circuit") == 5
    assert compute_sjf_bonus(1001, "circuit") == 0
    assert compute_sjf_bonus(5000, "calibration") == 5
    assert compute_sjf_bonus(5000, None) == 0
