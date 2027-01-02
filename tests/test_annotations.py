"""Public annotations must resolve without optional dataframe dependencies."""

import inspect
from datetime import date, datetime
from typing import get_type_hints

from get_weather_data.main import Weather
from get_weather_data.weather.location import LocationInput
from get_weather_data.weather.results import HourlyResult, WeatherResult


def test_result_annotations():
    """Resolve the dates as dataclass consumers do."""
    assert get_type_hints(WeatherResult)["date"] is date
    assert get_type_hints(HourlyResult)["observed_at"] is datetime


def test_weather_signatures():
    """Build public method signatures without importing pandas."""
    assert (
        inspect.signature(Weather.get).parameters["location"].annotation
        == LocationInput
    )
    assert inspect.signature(Weather.get_frame).return_annotation == "pd.DataFrame"
