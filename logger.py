import logging
import logging.handlers
import sys
from pathlib import Path
from typing import Optional

import yaml


class RecoveryTrackerLogger:
    """Centralized logging configuration for the recovery tracker."""

    def __init__(self, config_path: str = "config.yaml"):
        self.config = self._load_config(config_path)
        self.logger = self._setup_logger()

    def _load_config(self, config_path: str) -> dict:
        """Load logging configuration from YAML file."""
        try:
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
            return config.get('monitoring', {})
        except Exception as e:
            print(f"Warning: Could not load config from {config_path}: {e}")
            return self._get_default_config()

    def _get_default_config(self) -> dict:
        """Return default logging configuration."""
        return {
            'log_level': 'INFO',
            'log_file': 'recovery_tracker.log',
            'max_log_size_mb': 10,
            'backup_count': 3
        }

    def _setup_logger(self) -> logging.Logger:
        """Set up and configure the logger."""
        logger = logging.getLogger('recovery_tracker')
        logger.setLevel(getattr(logging, self.config.get('log_level', 'INFO').upper()))

        # Remove any existing handlers
        logger.handlers.clear()

        # Create formatters
        file_formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(funcName)s:%(lineno)d - %(message)s'
        )
        console_formatter = logging.Formatter(
            '%(asctime)s - %(levelname)s - %(message)s'
        )

        # Console handler
        console_handler = logging.StreamHandler(sys.stdout)
        console_handler.setFormatter(console_formatter)
        logger.addHandler(console_handler)

        # File handler with rotation
        log_file = self.config.get('log_file', 'recovery_tracker.log')
        max_bytes = self.config.get('max_log_size_mb', 10) * 1024 * 1024
        backup_count = self.config.get('backup_count', 3)

        file_handler = logging.handlers.RotatingFileHandler(
            log_file,
            maxBytes=max_bytes,
            backupCount=backup_count
        )
        file_handler.setFormatter(file_formatter)
        logger.addHandler(file_handler)

        return logger

    def get_logger(self) -> logging.Logger:
        """Get the configured logger instance."""
        return self.logger


# Global logger instance
_logger_instance: Optional[RecoveryTrackerLogger] = None


def get_logger(config_path: str = "config.yaml") -> logging.Logger:
    """Get the global logger instance."""
    global _logger_instance
    if _logger_instance is None:
        _logger_instance = RecoveryTrackerLogger(config_path)
    return _logger_instance.get_logger()


def log_transaction(chain: str, tx_hash: str, sender: str, receiver: str,
                   amount: str, asset: str, usd_value: float, memo_status: str = "unknown"):
    """Log transaction details in a structured format."""
    logger = get_logger()
    logger.info(
        f"TRANSACTION | Chain: {chain} | TX: {tx_hash} | "
        f"From: {sender} | To: {receiver} | Amount: {amount} {asset} | "
        f"USD: ${usd_value:.2f} | Memo: {memo_status}"
    )


def log_alert(chain: str, tx_hash: str, alert_type: str, message: str):
    """Log alert events."""
    logger = get_logger()
    logger.warning(
        f"ALERT | Chain: {chain} | TX: {tx_hash} | Type: {alert_type} | {message}"
    )


def log_error(chain: str, error_type: str, message: str, exception: Optional[Exception] = None):
    """Log errors with optional exception details."""
    logger = get_logger()
    error_msg = f"ERROR | Chain: {chain} | Type: {error_type} | {message}"
    if exception:
        error_msg += f" | Exception: {str(exception)}"
    logger.error(error_msg)


def log_price_update(xlm_price: float, xrp_price: float):
    """Log price updates."""
    logger = get_logger()
    logger.info(f"PRICE_UPDATE | XLM: ${xlm_price:.4f} | XRP: ${xrp_price:.4f}")
