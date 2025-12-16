#!/usr/bin/env python3
"""
Unified Recovery Tracker - Complete Merged Code

This is a merged version of all Python modules into a single file.
Original blockchain transaction monitoring system for XLM (Stellar) and XRP (Ripple).

Features:
- Real-time transaction monitoring
- Configurable alert thresholds
- Multiple alert channels (console, email, webhook)
- Persistent transaction storage
- Automatic price updates
- Comprehensive logging

Author: Recovery Tracker System
"""

import abc
import asyncio
import logging
import logging.handlers
import smtplib
import sqlite3
import sys
import threading
import time
import signal
import tempfile
import os
import unittest
from abc import ABC, abstractmethod
from contextlib import contextmanager
from datetime import datetime, timedelta
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
from pathlib import Path
from typing import Dict, Any, Optional, List, Tuple
from unittest.mock import Mock, patch, MagicMock

import requests
import yaml
from stellar_sdk import Server
from xrpl.asyncio.clients import AsyncWebsocketClient
from xrpl.models.requests import Subscribe

# =============================================================================
# LOGGER MODULE
# =============================================================================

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

# =============================================================================
# DATABASE MODULE
# =============================================================================

class TransactionDatabase:
    """SQLite database for storing transaction data."""

    def __init__(self, db_path: str = "transactions.db", config_path: str = "config.yaml"):
        self.db_path = db_path
        self.config = self._load_config(config_path)
        self.max_records = self.config.get('max_records', 10000)
        self._lock = threading.Lock()
        self._init_db()

    def _load_config(self, config_path: str) -> dict:
        """Load database configuration."""
        try:
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
            return config.get('database', {})
        except Exception:
            return {'max_records': 10000}

    @contextmanager
    def _get_connection(self):
        """Context manager for database connections."""
        conn = sqlite3.connect(self.db_path, check_same_thread=False)
        try:
            yield conn
        finally:
            conn.close()

    def _init_db(self):
        """Initialize database tables."""
        with self._get_connection() as conn:
            conn.execute('''
                CREATE TABLE IF NOT EXISTS transactions (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    chain TEXT NOT NULL,
                    tx_hash TEXT UNIQUE NOT NULL,
                    sender TEXT NOT NULL,
                    receiver TEXT NOT NULL,
                    amount TEXT NOT NULL,
                    asset TEXT NOT NULL,
                    usd_value REAL NOT NULL,
                    memo_status TEXT DEFAULT 'unknown',
                    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                    alert_triggered BOOLEAN DEFAULT FALSE
                )
            ''')

            # Create indexes for better query performance
            conn.execute('CREATE INDEX IF NOT EXISTS idx_chain_timestamp ON transactions(chain, timestamp)')
            conn.execute('CREATE INDEX IF NOT EXISTS idx_tx_hash ON transactions(tx_hash)')
            conn.execute('CREATE INDEX IF NOT EXISTS idx_usd_value ON transactions(usd_value)')

            conn.commit()

    def store_transaction(self, chain: str, tx_hash: str, sender: str, receiver: str,
                         amount: str, asset: str, usd_value: float, memo_status: str = "unknown") -> bool:
        """Store a transaction in the database."""
        with self._lock:
            try:
                with self._get_connection() as conn:
                    conn.execute('''
                        INSERT OR REPLACE INTO transactions
                        (chain, tx_hash, sender, receiver, amount, asset, usd_value, memo_status)
                        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    ''', (chain, tx_hash, sender, receiver, amount, asset, usd_value, memo_status))

                    conn.commit()

                    # Clean up old records if we exceed max_records
                    self._cleanup_old_records(conn)

                return True
            except Exception as e:
                print(f"Database error storing transaction {tx_hash}: {e}")
                return False

    def _cleanup_old_records(self, conn):
        """Remove old records to maintain max_records limit."""
        try:
            # Keep only the most recent max_records transactions
            conn.execute('''
                DELETE FROM transactions
                WHERE id NOT IN (
                    SELECT id FROM transactions
                    ORDER BY timestamp DESC
                    LIMIT ?
                )
            ''', (self.max_records,))
            conn.commit()
        except Exception as e:
            print(f"Error cleaning up old records: {e}")

    def get_transaction(self, tx_hash: str) -> Optional[Dict[str, Any]]:
        """Retrieve a transaction by hash."""
        with self._get_connection() as conn:
            cursor = conn.execute('''
                SELECT chain, tx_hash, sender, receiver, amount, asset, usd_value, memo_status, timestamp, alert_triggered
                FROM transactions WHERE tx_hash = ?
            ''', (tx_hash,))

            row = cursor.fetchone()
            if row:
                return {
                    'chain': row[0],
                    'tx_hash': row[1],
                    'sender': row[2],
                    'receiver': row[3],
                    'amount': row[4],
                    'asset': row[5],
                    'usd_value': row[6],
                    'memo_status': row[7],
                    'timestamp': row[8],
                    'alert_triggered': bool(row[9])
                }
        return None

    def get_recent_transactions(self, chain: str = None, limit: int = 100) -> List[Dict[str, Any]]:
        """Get recent transactions, optionally filtered by chain."""
        with self._get_connection() as conn:
            if chain:
                cursor = conn.execute('''
                    SELECT chain, tx_hash, sender, receiver, amount, asset, usd_value, memo_status, timestamp, alert_triggered
                    FROM transactions
                    WHERE chain = ?
                    ORDER BY timestamp DESC
                    LIMIT ?
                ''', (chain, limit))
            else:
                cursor = conn.execute('''
                    SELECT chain, tx_hash, sender, receiver, amount, asset, usd_value, memo_status, timestamp, alert_triggered
                    FROM transactions
                    ORDER BY timestamp DESC
                    LIMIT ?
                ''', (limit,))

            transactions = []
            for row in cursor.fetchall():
                transactions.append({
                    'chain': row[0],
                    'tx_hash': row[1],
                    'sender': row[2],
                    'receiver': row[3],
                    'amount': row[4],
                    'asset': row[5],
                    'usd_value': row[6],
                    'memo_status': row[7],
                    'timestamp': row[8],
                    'alert_triggered': bool(row[9])
                })
            return transactions

    def get_alert_candidates(self, threshold_usd: float = 1000) -> List[Dict[str, Any]]:
        """Get transactions that should trigger alerts (high value, no memo/tag)."""
        with self._get_connection() as conn:
            cursor = conn.execute('''
                SELECT chain, tx_hash, sender, receiver, amount, asset, usd_value, memo_status, timestamp
                FROM transactions
                WHERE usd_value >= ? AND alert_triggered = FALSE AND memo_status IN ('missing', 'none')
                ORDER BY timestamp DESC
            ''', (threshold_usd,))

            candidates = []
            for row in cursor.fetchall():
                candidates.append({
                    'chain': row[0],
                    'tx_hash': row[1],
                    'sender': row[2],
                    'receiver': row[3],
                    'amount': row[4],
                    'asset': row[5],
                    'usd_value': row[6],
                    'memo_status': row[7],
                    'timestamp': row[8]
                })
            return candidates

    def mark_alert_triggered(self, tx_hash: str):
        """Mark that an alert has been triggered for a transaction."""
        with self._lock:
            try:
                with self._get_connection() as conn:
                    conn.execute('''
                        UPDATE transactions SET alert_triggered = TRUE WHERE tx_hash = ?
                    ''', (tx_hash,))
                    conn.commit()
            except Exception as e:
                print(f"Error marking alert triggered for {tx_hash}: {e}")

    def get_stats(self) -> Dict[str, Any]:
        """Get database statistics."""
        with self._get_connection() as conn:
            # Total transactions
            cursor = conn.execute('SELECT COUNT(*) FROM transactions')
            total_tx = cursor.fetchone()[0]

            # Transactions by chain
            cursor = conn.execute('SELECT chain, COUNT(*) FROM transactions GROUP BY chain')
            chain_stats = {row[0]: row[1] for row in cursor.fetchall()}

            # High value transactions (> $1000)
            cursor = conn.execute('SELECT COUNT(*) FROM transactions WHERE usd_value >= 1000')
            high_value_tx = cursor.fetchone()[0]

            # Alerted transactions
            cursor = conn.execute('SELECT COUNT(*) FROM transactions WHERE alert_triggered = TRUE')
            alerted_tx = cursor.fetchone()[0]

            # Date range
            cursor = conn.execute('SELECT MIN(timestamp), MAX(timestamp) FROM transactions')
            date_range = cursor.fetchone()

            return {
                'total_transactions': total_tx,
                'chain_breakdown': chain_stats,
                'high_value_transactions': high_value_tx,
                'alerted_transactions': alerted_tx,
                'date_range': {
                    'oldest': date_range[0],
                    'newest': date_range[1]
                } if date_range[0] else None
            }


# Global database instance
_db_instance: Optional[TransactionDatabase] = None


def get_database(db_path: str = "transactions.db", config_path: str = "config.yaml") -> TransactionDatabase:
    """Get the global database instance."""
    global _db_instance
    if _db_instance is None:
        _db_instance = TransactionDatabase(db_path, config_path)
    return _db_instance

# =============================================================================
# ALERTS MODULE
# =============================================================================

class AlertChannel:
    """Base class for alert channels."""

    def __init__(self, config: dict):
        self.config = config
        self.logger = get_logger()

    def send_alert(self, transaction: Dict[str, Any], alert_type: str, message: str) -> bool:
        """Send an alert through this channel."""
        raise NotImplementedError


class ConsoleAlertChannel(AlertChannel):
    """Console-based alert channel."""

    def send_alert(self, transaction: Dict[str, Any], alert_type: str, message: str) -> bool:
        """Print alert to console."""
        try:
            chain = transaction.get('chain', 'UNKNOWN')
            tx_hash = transaction.get('tx_hash', 'unknown')[:8]
            usd_value = transaction.get('usd_value', 0)

            if alert_type == 'missing_memo':
                print(f"\033[91m\033[1m⚠ MISSING MEMO - RECOVERY NEEDED on {chain} for TX: {tx_hash} (${usd_value:.2f})\033[0m")
            elif alert_type == 'missing_destination_tag':
                print(f"\033[91m\033[1m⚠ MISSING DESTINATION TAG - RECOVERY NEEDED on {chain} for TX: {tx_hash} (${usd_value:.2f})\033[0m")
            else:
                print(f"\033[93m\033[1m⚠ ALERT: {alert_type.upper()} on {chain} for TX: {tx_hash} - {message}\033[0m")

            return True
        except Exception as e:
            self.logger.error(f"Console alert failed: {e}")
            return False


class EmailAlertChannel(AlertChannel):
    """Email-based alert channel."""

    def send_alert(self, transaction: Dict[str, Any], alert_type: str, message: str) -> bool:
        """Send alert via email."""
        try:
            if not self.config.get('enabled', False):
                return False

            # Build email content
            subject = f"🚨 Recovery Alert: {alert_type.replace('_', ' ').title()} on {transaction.get('chain', 'UNKNOWN')}"

            body = self._build_email_body(transaction, alert_type, message)

            # Create message
            msg = MIMEMultipart()
            msg['From'] = self.config.get('username', 'recovery-tracker@localhost')
            msg['To'] = ', '.join(self.config.get('recipients', []))
            msg['Subject'] = subject

            msg.attach(MIMEText(body, 'html'))

            # Send email
            server = smtplib.SMTP(self.config.get('smtp_server', 'localhost'), self.config.get('smtp_port', 25))

            if self.config.get('smtp_port') == 587:  # TLS
                server.starttls()

            if 'username' in self.config and 'password' in self.config:
                server.login(self.config['username'], self.config['password'])

            server.send_message(msg)
            server.quit()

            self.logger.info(f"Email alert sent for TX: {transaction.get('tx_hash', 'unknown')[:8]}")
            return True

        except Exception as e:
            self.logger.error(f"Email alert failed: {e}")
            return False

    def _build_email_body(self, transaction: Dict[str, Any], alert_type: str, message: str) -> str:
        """Build HTML email body."""
        chain = transaction.get('chain', 'UNKNOWN')
        tx_hash = transaction.get('tx_hash', 'unknown')
        sender = transaction.get('sender', 'unknown')
        receiver = transaction.get('receiver', 'unknown')
        amount = transaction.get('amount', 'unknown')
        asset = transaction.get('asset', 'unknown')
        usd_value = transaction.get('usd_value', 0)
        timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

        return f"""
        <html>
        <body>
            <h2 style="color: #d32f2f;">🚨 Recovery Alert Required</h2>
            <p><strong>Alert Type:</strong> {alert_type.replace('_', ' ').title()}</p>
            <p><strong>Blockchain:</strong> {chain}</p>
            <p><strong>Transaction Hash:</strong> {tx_hash}</p>
            <p><strong>Timestamp:</strong> {timestamp}</p>

            <h3>Transaction Details:</h3>
            <ul>
                <li><strong>From:</strong> {sender}</li>
                <li><strong>To:</strong> {receiver}</li>
                <li><strong>Amount:</strong> {amount} {asset}</li>
                <li><strong>USD Value:</strong> ${usd_value:.2f}</li>
            </ul>

            <p><strong>Message:</strong> {message}</p>

            <hr>
            <p style="color: #666; font-size: 12px;">
                This alert was generated by the Recovery Tracker system.<br>
                Please investigate this transaction immediately.
            </p>
        </body>
        </html>
        """


class WebhookAlertChannel(AlertChannel):
    """Webhook-based alert channel."""

    def send_alert(self, transaction: Dict[str, Any], alert_type: str, message: str) -> bool:
        """Send alert via webhook."""
        try:
            if not self.config.get('enabled', False):
                return False

            url = self.config.get('url')
            if not url:
                return False

            headers = self.config.get('headers', {'Content-Type': 'application/json'})

            payload = {
                'alert_type': alert_type,
                'message': message,
                'transaction': transaction,
                'timestamp': datetime.now().isoformat(),
                'system': 'recovery_tracker'
            }

            response = requests.post(url, json=payload, headers=headers, timeout=10)

            if response.status_code in [200, 201, 202]:
                self.logger.info(f"Webhook alert sent for TX: {transaction.get('tx_hash', 'unknown')[:8]}")
                return True
            else:
                self.logger.error(f"Webhook alert failed with status {response.status_code}: {response.text}")
                return False

        except Exception as e:
            self.logger.error(f"Webhook alert failed: {e}")
            return False


class AlertManager:
    """Manages multiple alert channels."""

    def __init__(self, config_path: str = "config.yaml"):
        self.config = self._load_config(config_path)
        self.channels = self._setup_channels()
        self.logger = get_logger()

    def _load_config(self, config_path: str) -> dict:
        """Load alert configuration."""
        try:
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
            return config.get('alerts', {})
        except Exception as e:
            self.logger.warning(f"Could not load alert config: {e}")
            return {'enabled': True, 'channels': ['console']}

    def _setup_channels(self) -> List[AlertChannel]:
        """Initialize alert channels based on configuration."""
        channels = []
        enabled_channels = self.config.get('channels', ['console'])

        if 'console' in enabled_channels:
            channels.append(ConsoleAlertChannel(self.config))

        if 'email' in enabled_channels and self.config.get('email', {}).get('enabled', False):
            channels.append(EmailAlertChannel(self.config.get('email', {})))

        if 'webhook' in enabled_channels and self.config.get('webhook', {}).get('enabled', False):
            channels.append(WebhookAlertChannel(self.config.get('webhook', {})))

        return channels

    def send_recovery_alert(self, transaction: Dict[str, Any], alert_type: str, message: str):
        """Send recovery alert through all enabled channels."""
        if not self.config.get('enabled', True):
            return

        chain = transaction.get('chain', 'UNKNOWN')
        tx_hash = transaction.get('tx_hash', 'unknown')

        # Log the alert
        log_alert(chain, tx_hash, alert_type, message)

        # Send through all channels
        success_count = 0
        for channel in self.channels:
            try:
                if channel.send_alert(transaction, alert_type, message):
                    success_count += 1
            except Exception as e:
                self.logger.error(f"Alert channel {type(channel).__name__} failed: {e}")

        if success_count == 0:
            self.logger.error(f"All alert channels failed for TX: {tx_hash}")
        else:
            self.logger.info(f"Alert sent through {success_count}/{len(self.channels)} channels for TX: {tx_hash}")

    def test_alerts(self):
        """Send a test alert through all channels."""
        test_transaction = {
            'chain': 'TEST',
            'tx_hash': 'test_tx_hash_12345',
            'sender': 'test_sender',
            'receiver': 'test_receiver',
            'amount': '1000',
            'asset': 'TEST',
            'usd_value': 1000.0
        }

        self.send_recovery_alert(test_transaction, 'test_alert', 'This is a test alert from the Recovery Tracker system.')


# Global alert manager instance
_alert_manager_instance: Optional[AlertManager] = None


def get_alert_manager(config_path: str = "config.yaml") -> AlertManager:
    """Get the global alert manager instance."""
    global _alert_manager_instance
    if _alert_manager_instance is None:
        _alert_manager_instance = AlertManager(config_path)
    return _alert_manager_instance

# =============================================================================
# PRICE SERVICE MODULE
# =============================================================================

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

# =============================================================================
# MAIN APPLICATION MODULE
# =============================================================================

class BaseWatcher(ABC):
    """Base class for blockchain watchers with enhanced error handling and monitoring."""

    def __init__(self, exchange_address: str, chain_name: str, config_path: str = "config.yaml"):
        self.exchange_address = exchange_address
        self.chain_name = chain_name
        self.config_path = config_path

        # Load configuration
        self.config = self._load_config()
        self.alert_threshold = self.config.get('alert_threshold_usd', 1000)
        self.max_retries = self.config.get('max_retry_attempts', 5)
        self.retry_delay = self.config.get('retry_delay_seconds', 10)

        # Initialize services
        self.logger = get_logger(config_path)
        self.database = get_database(config_path=config_path)
        self.alert_manager = get_alert_manager(config_path)
        self.price_service = get_price_service(config_path)

        # Connection state
        self.connected = False
        self.last_heartbeat = time.time()
        self.heartbeat_interval = 60  # seconds

    def _load_config(self) -> dict:
        """Load monitoring configuration."""
        try:
            with open(self.config_path, 'r') as f:
                config = yaml.safe_load(f)
            return config.get('monitoring', {})
        except Exception as e:
            self.logger.warning(f"Could not load config for {self.chain_name}: {e}")
            return {'alert_threshold_usd': 1000}

    @abstractmethod
    def connect(self) -> bool:
        """Establish connection to blockchain network."""
        pass

    @abstractmethod
    def process_transaction(self, tx_data: Dict[str, Any]) -> None:
        """Process a single transaction."""
        pass

    @abstractmethod
    def check_recovery_needed(self, tx_data: Dict[str, Any]) -> Optional[str]:
        """Check if transaction needs recovery assistance."""
        pass

    def run(self) -> None:
        """Main watcher loop with enhanced error handling."""
        retry_count = 0

        while retry_count < self.max_retries:
            try:
                if not self.connect():
                    retry_count += 1
                    self.logger.warning(f"{self.chain_name} connection failed, retry {retry_count}/{self.max_retries}")
                    time.sleep(self.retry_delay * retry_count)  # Exponential backoff
                    continue

                self.logger.info(f"{self.chain_name} watcher connected and monitoring")
                retry_count = 0  # Reset retry count on successful connection

                # Start heartbeat monitoring
                heartbeat_thread = threading.Thread(target=self._heartbeat_monitor, daemon=True)
                heartbeat_thread.start()

                # Start monitoring
                self.monitor()

            except Exception as e:
                log_error(self.chain_name, 'watcher_error', f'Watcher error: {e}', e)
                retry_count += 1
                if retry_count < self.max_retries:
                    time.sleep(self.retry_delay)
                else:
                    self.logger.error(f"{self.chain_name} watcher failed permanently after {self.max_retries} retries")

    def _heartbeat_monitor(self) -> None:
        """Monitor connection health via heartbeat."""
        while self.connected:
            current_time = time.time()
            if current_time - self.last_heartbeat > self.heartbeat_interval * 2:
                self.logger.warning(f"{self.chain_name} heartbeat missed, potential connection issue")
            time.sleep(self.heartbeat_interval)

    def _update_heartbeat(self) -> None:
        """Update heartbeat timestamp."""
        self.last_heartbeat = time.time()

    def _store_transaction(self, tx_hash: str, sender: str, receiver: str,
                          amount: str, asset: str, usd_value: float, memo_status: str) -> None:
        """Store transaction in database."""
        try:
            self.database.store_transaction(
                chain=self.chain_name,
                tx_hash=tx_hash,
                sender=sender,
                receiver=receiver,
                amount=amount,
                asset=asset,
                usd_value=usd_value,
                memo_status=memo_status
            )
        except Exception as e:
            log_error(self.chain_name, 'database_error', f'Failed to store transaction {tx_hash}', e)

    def _check_and_alert(self, tx_data: Dict[str, Any]) -> None:
        """Check transaction and send alerts if needed."""
        try:
            recovery_issue = self.check_recovery_needed(tx_data)
            if recovery_issue:
                alert_type = 'missing_memo' if self.chain_name == 'XLM' else 'missing_destination_tag'
                self.alert_manager.send_recovery_alert(tx_data, alert_type, recovery_issue)
                self.database.mark_alert_triggered(tx_data['tx_hash'])
        except Exception as e:
            log_error(self.chain_name, 'alert_error', f'Alert processing failed for {tx_data.get("tx_hash", "unknown")}', e)

    @abstractmethod
    def monitor(self) -> None:
        """Monitor blockchain for new transactions."""
        pass


class XLMWatcher(BaseWatcher):
    """Stellar (XLM) blockchain watcher."""

    def __init__(self, exchange_address: str, config_path: str = "config.yaml"):
        super().__init__(exchange_address, "XLM", config_path)
        self.api_config = self._load_api_config()
        self.server = Server(self.api_config.get('horizon_url', 'https://horizon.stellar.org'))

    def _load_api_config(self) -> dict:
        """Load Stellar API configuration."""
        try:
            with open(self.config_path, 'r') as f:
                config = yaml.safe_load(f)
            return config.get('apis', {}).get('stellar', {})
        except Exception:
            return {'horizon_url': 'https://horizon.stellar.org'}

    def connect(self) -> bool:
        """Connect to Stellar network."""
        try:
            # Test connection
            self.server.root().call()
            self.connected = True
            self._update_heartbeat()
            self.logger.info("Connected to Stellar network")
            return True
        except Exception as e:
            log_error('XLM', 'connection_failed', 'Failed to connect to Stellar network', e)
            self.connected = False
            return False

    def process_transaction(self, payment: Dict[str, Any]) -> None:
        """Process Stellar payment transaction."""
        try:
            tx_hash = payment.get('transaction_hash', 'unknown')
            sender = payment.get('from', 'unknown')
            receiver = payment.get('to', 'unknown')
            amount = payment.get('amount', 'unknown')
            asset = payment.get('asset_type', 'XLM')

            # Get current price
            xlm_price, _ = self.price_service.get_prices()

            # Calculate USD value
            if asset == 'native':
                usd_value = float(amount) * xlm_price
            else:
                usd_value = 0

            # Check if transaction meets alert threshold
            if usd_value >= self.alert_threshold:
                # Check for memo by fetching full transaction
                memo_status = self._get_memo_status(tx_hash)

                # Log transaction
                log_transaction(self.chain_name, tx_hash, sender, receiver, amount, asset, usd_value, memo_status)

                # Store in database
                self._store_transaction(tx_hash, sender, receiver, amount, asset, usd_value, memo_status)

                # Prepare transaction data for alerts
                tx_data = {
                    'chain': self.chain_name,
                    'tx_hash': tx_hash,
                    'sender': sender,
                    'receiver': receiver,
                    'amount': amount,
                    'asset': asset,
                    'usd_value': usd_value,
                    'memo_status': memo_status
                }

                # Check for recovery alerts
                self._check_and_alert(tx_data)

        except Exception as e:
            log_error('XLM', 'transaction_processing', f'Failed to process payment: {e}', e)

    def _get_memo_status(self, tx_hash: str) -> str:
        """Get memo status for a transaction by fetching full transaction details."""
        try:
            # Fetch the full transaction to get memo information
            transaction = self.server.transactions().transaction(tx_hash).call()

            # Check if transaction has a memo
            if hasattr(transaction, 'memo') and transaction.memo:
                return 'present'
            elif hasattr(transaction, 'memo_text') and transaction.memo_text:
                return 'present'
            elif hasattr(transaction, 'memo_hash') and transaction.memo_hash:
                return 'present'
            elif hasattr(transaction, 'memo_return') and transaction.memo_return:
                return 'present'
            else:
                return 'missing'
        except Exception as e:
            # If we can't fetch transaction details, assume missing memo
            self.logger.warning(f"Could not fetch memo for transaction {tx_hash}: {e}")
            return 'missing'

    def check_recovery_needed(self, tx_data: Dict[str, Any]) -> Optional[str]:
        """Check if XLM transaction needs recovery due to missing memo."""
        if tx_data.get('usd_value', 0) >= self.alert_threshold and tx_data.get('memo_status') == 'missing':
            return f"High-value XLM transaction (${tx_data['usd_value']:.2f}) missing memo for recovery"
        return None

    def monitor(self) -> None:
        """Monitor Stellar network for payments."""
        try:
            # Use cursor('now') to only get new payments after startup
            payments_stream = self.server.payments().cursor('now').stream()

            for payment in payments_stream:
                self._update_heartbeat()
                self.process_transaction(payment)

        except Exception as e:
            log_error('XLM', 'monitoring_error', f'Stellar monitoring error: {e}', e)
            self.connected = False
            raise


class XRPWatcher(BaseWatcher):
    """Ripple (XRP) blockchain watcher."""

    def __init__(self, exchange_address: str, config_path: str = "config.yaml"):
        super().__init__(exchange_address, "XRP", config_path)
        self.api_config = self._load_api_config()
        self.client = AsyncWebsocketClient(self.api_config.get('websocket_url', 'wss://s1.ripple.com/'))

    def _load_api_config(self) -> dict:
        """Load Ripple API configuration."""
        try:
            with open(self.config_path, 'r') as f:
                config = yaml.safe_load(f)
            return config.get('apis', {}).get('ripple', {})
        except Exception:
            return {'websocket_url': 'wss://s1.ripple.com/'}

    def connect(self) -> bool:
        """Connect to Ripple network."""
        try:
            # Connection will be established in monitor() method
            self.connected = True
            self._update_heartbeat()
            self.logger.info("Connected to Ripple network")
            return True
        except Exception as e:
            log_error('XRP', 'connection_failed', 'Failed to connect to Ripple network', e)
            self.connected = False
            return False

    def process_transaction(self, tx: Dict[str, Any]) -> None:
        """Process Ripple transaction."""
        try:
            tx_hash = tx.get('hash', 'unknown')
            account = tx.get('Account', 'unknown')
            destination = tx.get('Destination', 'unknown')
            amount = tx.get('Amount', 'unknown')
            tx_type = tx.get('TransactionType', 'unknown')

            # Only process Payment transactions
            if tx_type != 'Payment':
                return

            # Get current price
            _, xrp_price = self.price_service.get_prices()

            # Calculate USD value
            if isinstance(amount, str) and amount.isdigit():
                xrp_amount = int(amount) / 1e6
                usd_value = xrp_amount * xrp_price
            else:
                usd_value = 0

            # Check if transaction meets alert threshold
            if usd_value >= self.alert_threshold:
                # Check for destination tag
                destination_tag = tx.get('DestinationTag')
                memo_status = 'present' if destination_tag is not None else 'missing'

                # Log transaction
                log_transaction(self.chain_name, tx_hash, account, destination,
                              f"{xrp_amount:.6f}", 'XRP', usd_value, memo_status)

                # Store in database
                self._store_transaction(tx_hash, account, destination,
                                      f"{xrp_amount:.6f}", 'XRP', usd_value, memo_status)

                # Prepare transaction data for alerts
                tx_data = {
                    'chain': self.chain_name,
                    'tx_hash': tx_hash,
                    'sender': account,
                    'receiver': destination,
                    'amount': f"{xrp_amount:.6f}",
                    'asset': 'XRP',
                    'usd_value': usd_value,
                    'memo_status': memo_status
                }

                # Check for recovery alerts
                self._check_and_alert(tx_data)

        except Exception as e:
            log_error('XRP', 'transaction_processing', f'Failed to process transaction: {e}', e)

    def check_recovery_needed(self, tx_data: Dict[str, Any]) -> Optional[str]:
        """Check if XRP transaction needs recovery due to missing destination tag."""
        if tx_data.get('usd_value', 0) >= self.alert_threshold and tx_data.get('memo_status') == 'missing':
            return f"High-value XRP transaction (${tx_data['usd_value']:.2f}) missing destination tag for recovery"
        return None

    def monitor(self) -> None:
        """Monitor Ripple network for transactions."""
        async def run_websocket():
            client = AsyncWebsocketClient(self.api_config.get('websocket_url', 'wss://s1.ripple.com/'))
            try:
                async with client:
                    subscribe_request = Subscribe(streams=["transactions"])
                    await client.send(subscribe_request)

                    async for message in client:
                        self._update_heartbeat()

                        if message.get('type') == 'transaction':
                            tx = message.get('transaction', {})
                            self.process_transaction(tx)

            except Exception as e:
                log_error('XRP', 'websocket_error', f'WebSocket error: {e}', e)
                self.connected = False
                raise

        try:
            asyncio.run(run_websocket())
        except Exception as e:
            log_error('XRP', 'monitoring_error', f'Ripple monitoring error: {e}', e)
            self.connected = False
            raise


class RecoveryTracker:
    """Main recovery tracker application."""

    def __init__(self, config_path: str = "config.yaml"):
        self.config_path = config_path
        self.config = self._load_config()
        self.logger = get_logger(config_path)

        # Services
        self.price_service = get_price_service(config_path)
        self.database = get_database(config_path=config_path)
        self.alert_manager = get_alert_manager(config_path)

        # Watchers
        self.watchers = []
        self.threads = []

        # Shutdown handling
        self.running = False
        signal.signal(signal.SIGINT, self._signal_handler)
        signal.signal(signal.SIGTERM, self._signal_handler)

    def _load_config(self) -> dict:
        """Load main configuration."""
        try:
            with open(self.config_path, 'r') as f:
                return yaml.safe_load(f)
        except Exception as e:
            self.logger.error(f"Failed to load config: {e}")
            sys.exit(1)

    def _signal_handler(self, signum, frame):
        """Handle shutdown signals gracefully."""
        self.logger.info(f"Received signal {signum}, initiating shutdown...")
        self.stop()

    def initialize_services(self) -> None:
        """Initialize all services."""
        try:
            # Start price service
            self.price_service.start()
            self.logger.info("Price service initialized")

            # Test alert system
            self.alert_manager.test_alerts()
            self.logger.info("Alert system initialized")

        except Exception as e:
            self.logger.error(f"Failed to initialize services: {e}")
            sys.exit(1)

    def create_watchers(self) -> None:
        """Create blockchain watchers."""
        exchanges = self.config.get('exchanges', {})

        # XLM Watcher
        xlm_config = exchanges.get('xlm', {})
        if xlm_config:
            xlm_watcher = XLMWatcher(xlm_config['address'], self.config_path)
            self.watchers.append(xlm_watcher)
            self.logger.info(f"Created XLM watcher for {xlm_config['name']}")

        # XRP Watcher
        xrp_config = exchanges.get('xrp', {})
        if xrp_config:
            xrp_watcher = XRPWatcher(xrp_config['address'], self.config_path)
            self.watchers.append(xrp_watcher)
            self.logger.info(f"Created XRP watcher for {xrp_config['name']}")

    def start_monitoring(self) -> None:
        """Start all watchers."""
        self.running = True

        for watcher in self.watchers:
            thread = threading.Thread(target=watcher.run, daemon=True)
            thread.start()
            self.threads.append(thread)
            self.logger.info(f"Started {watcher.chain_name} watcher thread")

    def print_startup_info(self) -> None:
        """Print startup information."""
        monitoring_config = self.config.get('monitoring', {})
        alert_threshold = monitoring_config.get('alert_threshold_usd', 1000)

        print("🚀 Starting Unified Recovery Tracker")
        print(f"Monitoring XLM payments >${alert_threshold} in real-time")
        print(f"Monitoring XRP transactions >${alert_threshold} in real-time")
        print("Only new transactions after startup will be monitored.\n")

        # Show current prices
        xlm_price, xrp_price = self.price_service.get_prices()
        print(f"Current prices - XLM: ${xlm_price:.4f}, XRP: ${xrp_price:.4f}")

    def run(self) -> None:
        """Main application loop."""
        try:
            self.initialize_services()
            self.create_watchers()
            self.print_startup_info()
            self.start_monitoring()

            # Keep main thread alive
            while self.running:
                time.sleep(1)

        except KeyboardInterrupt:
            self.logger.info("Shutdown requested by user")
        except Exception as e:
            self.logger.error(f"Critical error in main loop: {e}")
        finally:
            self.stop()

    def stop(self) -> None:
        """Shutdown all services gracefully."""
        if not self.running:
            return

        self.logger.info("Shutting down Recovery Tracker...")
        self.running = False

        # Stop price service
        try:
            self.price_service.stop()
        except Exception as e:
            self.logger.error(f"Error stopping price service: {e}")

        # Wait for threads to finish
        for thread in self.threads:
            if thread.is_alive():
                thread.join(timeout=5)

        self.logger.info("Recovery Tracker shutdown complete")


def main():
    """Application entry point."""
    tracker = RecoveryTracker()
    tracker.run()


if __name__ == "__main__":
    main()

# =============================================================================
# UNIT TESTS MODULE
# =============================================================================

class TestRecoveryTrackerLogger(unittest.TestCase):
    """Test cases for the logging system."""

    def setUp(self):
        self.config = {
            'monitoring': {
                'log_level': 'DEBUG',
                'log_file': 'test.log',
                'max_log_size_mb': 1,
                'backup_count': 1
            }
        }

    def test_logger_initialization(self):
        """Test logger initialization with config."""
        with patch('yaml.safe_load', return_value=self.config):
            logger = RecoveryTrackerLogger()
            self.assertIsNotNone(logger.logger)
            self.assertEqual(logger.logger.level, 10)  # DEBUG level

    def test_default_config_fallback(self):
        """Test fallback to default config when loading fails."""
        with patch('builtins.open', side_effect=Exception("File not found")):
            logger = RecoveryTrackerLogger()
            self.assertIsNotNone(logger.logger)


class TestTransactionDatabase(unittest.TestCase):
    """Test cases for the transaction database."""

    def setUp(self):
        self.db_fd, self.db_path = tempfile.mkstemp()
        self.config = {'database': {'max_records': 100}}

    def tearDown(self):
        os.close(self.db_fd)
        os.unlink(self.db_path)

    def test_database_initialization(self):
        """Test database initialization."""
        db = TransactionDatabase(self.db_path)
        self.assertIsNotNone(db)
        self.assertEqual(db.max_records, 10000)  # Default value

    def test_store_and_retrieve_transaction(self):
        """Test storing and retrieving transactions."""
        db = TransactionDatabase(self.db_path)

        # Store transaction
        success = db.store_transaction(
            chain='TEST',
            tx_hash='test_hash_123',
            sender='sender_addr',
            receiver='receiver_addr',
            amount='100.0',
            asset='TEST',
            usd_value=1000.0,
            memo_status='present'
        )

        self.assertTrue(success)

        # Retrieve transaction
        tx = db.get_transaction('test_hash_123')
        self.assertIsNotNone(tx)
        self.assertEqual(tx['chain'], 'TEST')
        self.assertEqual(tx['usd_value'], 1000.0)

    def test_get_recent_transactions(self):
        """Test retrieving recent transactions."""
        db = TransactionDatabase(self.db_path)

        # Store multiple transactions
        for i in range(5):
            db.store_transaction(
                chain='TEST',
                tx_hash=f'test_hash_{i}',
                sender=f'sender_{i}',
                receiver=f'receiver_{i}',
                amount=f'{i}00.0',
                asset='TEST',
                usd_value=i * 1000.0,
                memo_status='present'
            )

        # Retrieve recent transactions
        recent = db.get_recent_transactions(limit=3)
        self.assertEqual(len(recent), 3)

    def test_alert_candidates(self):
        """Test getting alert candidates."""
        db = TransactionDatabase(self.db_path)

        # Store transactions with different memo statuses
        db.store_transaction(
            chain='XLM',
            tx_hash='alert_hash',
            sender='sender',
            receiver='receiver',
            amount='1000.0',
            asset='XLM',
            usd_value=2000.0,
            memo_status='missing'
        )

        db.store_transaction(
            chain='XLM',
            tx_hash='no_alert_hash',
            sender='sender',
            receiver='receiver',
            amount='100.0',
            asset='XLM',
            usd_value=200.0,
            memo_status='present'
        )

        # Get alert candidates
        candidates = db.get_alert_candidates(threshold_usd=1500)
        self.assertEqual(len(candidates), 1)
        self.assertEqual(candidates[0]['tx_hash'], 'alert_hash')


class TestAlertManager(unittest.TestCase):
    """Test cases for the alert system."""

    def setUp(self):
        self.config = {
            'alerts': {
                'enabled': True,
                'channels': ['console']
            }
        }

    def test_alert_manager_initialization(self):
        """Test alert manager initialization."""
        with patch('yaml.safe_load', return_value=self.config):
            manager = AlertManager()
            self.assertIsNotNone(manager.channels)
            self.assertEqual(len(manager.channels), 1)

    def test_console_alert_channel(self):
        """Test console alert channel."""
        channel = ConsoleAlertChannel(self.config)

        transaction = {
            'chain': 'TEST',
            'tx_hash': 'test_hash',
            'usd_value': 1500.0
        }

        # This should not raise an exception
        result = channel.send_alert(transaction, 'test_alert', 'Test message')
        self.assertTrue(result)


class TestPriceService(unittest.TestCase):
    """Test cases for the price service."""

    def setUp(self):
        self.config = {
            'monitoring': {
                'price_update_interval': 60
            },
            'apis': {
                'coingecko': {
                    'base_url': 'https://api.coingecko.com/api/v3',
                    'timeout_seconds': 5,
                    'retry_attempts': 2
                }
            }
        }

    def test_price_service_initialization(self):
        """Test price service initialization."""
        with patch('yaml.safe_load', return_value=self.config):
            service = PriceService()
            self.assertIsNotNone(service)
            self.assertEqual(service.update_interval, 60)

    @patch('requests.get')
    def test_price_fetch_success(self, mock_get):
        """Test successful price fetching."""
        mock_response = Mock()
        mock_response.json.return_value = {
            'stellar': {'usd': 0.15},
            'ripple': {'usd': 0.55}
        }
        mock_get.return_value = mock_response

        with patch('yaml.safe_load', return_value=self.config):
            service = PriceService()
            prices = service._fetch_prices()

            self.assertIsNotNone(prices)
            self.assertEqual(prices['xlm'], 0.15)
            self.assertEqual(prices['xrp'], 0.55)

    @patch('requests.get')
    def test_price_fetch_failure(self, mock_get):
        """Test price fetch failure handling."""
        mock_get.side_effect = Exception("Network error")

        with patch('yaml.safe_load', return_value=self.config):
            service = PriceService()
            prices = service._fetch_prices()

            self.assertIsNone(prices)


if __name__ == '__main__':
    unittest.main()
