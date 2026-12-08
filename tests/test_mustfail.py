from sqs_simulator._mustfail import is_nan


def test_is_nan():
    assert is_nan(float("nan")) and not is_nan(1.0)
