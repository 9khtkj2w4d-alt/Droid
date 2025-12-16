import time
import threading
import requests
from typing import Dict, Tuple, Optional
from datetime import datetime, timedelta

import yaml

from logger import get_logger, log_price_update, log_error


class PriceService:
    """Service for fetching and caching cryptocurrency prices."""

    def __init__(self, config_path: str = "config.yaml"):
        self.config = self._load_config(config_path)
        self.logger = get_logger()

        # Price cache
        self.prices = {'xlm': 0.1, 'xrp': 0.5}  # Default fallback prices
        self.last_update = datetime.min
        self.update_interval = self.config.get('price_update_interval', 300)  # 5 minutes default

        # Threading
        self._running = False
        self._thread = None
        self._lock = threading.Lock()

        # API configuration
        self.api_config = self.config.get('apis', {}).get('coingecko', {})
        self.base_url = self.api_config.get('base_url', 'https://api.coingecko.com/api/v3')
        self.timeout = self.api_config.get('timeout_seconds', 10)
        self.retry_attempts = self.api_config.get('retry_attempts', 3)

    def _load_config(self, config_path: str) -> dict:
        """Load price service configuration."""
        try:
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
            return config.get('monitoring', {})
        except Exception as e:
            self.logger.warning(f"Could not load price config: {e}")
            return {'price_update_interval': 300}

    def get_prices(self) -> Tuple[float, float]:
        """Get current XLM and XRP prices in USD."""
        with self._lock:
            return self.prices['xlm'], self.prices['xrp']

    def _fetch_prices(self) -> Optional[Dict[str, float]]:
        """Fetch current prices from CoinGecko API."""
        url = f"{self.base_url}/simple/price"
        params = {
            'ids': 'stellar,ripple',
            'vs_currencies': 'usd'
        }

        for attempt in range(self.retry_attempts):
            try:
                response = requests.get(url, params=params, timeout=self.timeout)
                response.raise_for_status()

                data = response.json()
                xlm_price = data.get('stellar', {}).get('usd', self.prices['xlm'])
                xrp_price = data.get('ripple', {}).get('usd', self.prices['xrp'])

                return {'xlm': xlm_price, 'xrp': xrp_price}

            except requests.exceptions.RequestException as e:
                log_error('PRICE_SERVICE', 'api_request_failed',
                         f'Price fetch attempt {attempt + 1} failed', e)
                if attempt < self.retry_attempts - 1:
                    time.sleep(2 ** attempt)  # Exponential backoff
                continue
            except Exception as e:
                log_error('PRICE_SERVICE', 'price_parse_error',
                         f'Failed to parse price data: {e}')
                break

        return None

    def update_prices(self) -> bool:
        """Update prices from API."""
        new_prices = self._fetch_prices()

        if new_prices:
            with self._lock:
                old_xlm, old_xrp = self.prices['xlm'], self.prices['xrp']
                self.prices.update(new_prices)
                self.last_update = datetime.now()

                # Log significant price changes (>5%)
                xlm_change = abs(new_prices['xlm'] - old_xlm) / old_xlm if old_xlm > 0 else 0
                xrp_change = abs(new_prices['xrp'] - old_xrp) / old_xrp if old_xrp > 0 else 0

                if xlm_change > 0.05 or xrp_change > 0.05:
                    self.logger.info(
                        f"PRICE_CHANGE | XLM: ${old_xlm:.4f} → ${new_prices['xlm']:.4f} "
                        f"({xlm_change:+.1%}) | XRP: ${old_xrp:.4f} → ${new_prices['xrp']:.4f} "
                        f"({xrp_change:+.1%})"
                    )

                log_price_update(new_prices['xlm'], new_prices['xrp'])
                return True
        else:
            self.logger.warning("Price update failed, keeping previous prices")
            return False

    def should_update(self) -> bool:
        """Check if prices should be updated based on time interval."""
        time_since_update = datetime.now() - self.last_update
        return time_since_update.total_seconds() >= self.update_interval

    def _price_update_loop(self):
        """Background thread for periodic price updates."""
        self.logger.info(f"Starting price update service (interval: {self.update_interval}s)")

        while self._running:
            try:
                if self.should_update():
                    self.update_prices()
                time.sleep(60)  # Check every minute
            except Exception as e:
                log_error('PRICE_SERVICE', 'update_loop_error',
                         f'Price update loop error: {e}')
                time.sleep(60)

    def start(self):
        """Start the price update service."""
        if self._thread and self._thread.is_alive():
            self.logger.warning("Price service already running")
            return

        self._running = True
        self._thread = threading.Thread(target=self._price_update_loop, daemon=True)
        self._thread.start()

        # Do initial price update
        self.update_prices()

        self.logger.info("Price service started")

    def stop(self):
        """Stop the price update service."""
        self._running = False
        if self._thread:
            self._thread.join(timeout=5)
        self.logger.info("Price service stopped")

    def get_price_info(self) -> Dict:
        """Get detailed price information for monitoring."""
        with self._lock:
            return {
                'xlm_price': self.prices['xlm'],
                'xrp_price': self.prices['xrp'],
                'last_update': self.last_update.isoformat() if self.last_update != datetime.min else None,
                'next_update': (self.last_update + timedelta(seconds=self.update_interval)).isoformat(),
                'update_interval_seconds': self.update_interval
            }


# Global price service instance
_price_service_instance: Optional[PriceService] = None


def get_price_service(config_path: str = "config.yaml") -> PriceService:
    """Get the global price service instance."""
    global _price_service_instance
    if _price_service_instance is None:
        _price_service_instance = PriceService(config_path)
    return _price_service_instance
