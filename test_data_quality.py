import pytest

def validate_telemetry(temp, vib, status):
    if temp is None or vib is None:
        return False
    if temp > 85.0 or vib > 8.0:
        return status == "Critical"
    return True

def test_high_temperature_is_critical():
    assert validate_telemetry(90.0, 5.0, "Critical") == True

def test_normal_temperature_is_not_critical():
    assert validate_telemetry(70.0, 5.0, "Running") == True

def test_missing_data_fails():
    assert validate_telemetry(None, 5.0, "Unknown") == False
