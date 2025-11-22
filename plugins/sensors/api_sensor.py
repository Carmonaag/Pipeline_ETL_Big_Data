from airflow.sensors.base import BaseSensorOperator
from airflow.utils.decorators import apply_defaults
import requests

class ApiSensor(BaseSensorOperator):
    """
    Custom sensor to check if an API is available.
    """

    @apply_defaults
    def __init__(self, api_url: str, method: str = 'GET', headers: dict = None, *args, **kwargs):
        super(ApiSensor, self).__init__(*args, **kwargs)
        self.api_url = api_url
        self.method = method
        self.headers = headers

    def poke(self, context):
        self.log.info(f"Poking API at {self.api_url}")
        try:
            response = requests.request(self.method, self.api_url, headers=self.headers, timeout=self.timeout)
            response.raise_for_status()
            self.log.info("API is available.")
            return True
        except requests.exceptions.RequestException as e:
            self.log.error(f"API not available: {e}")
            return False
