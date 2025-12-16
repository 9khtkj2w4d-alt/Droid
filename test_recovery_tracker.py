#!/usr/bin/env python3
"""
Unit tests for the Unified Recovery Tracker system.
"""

import unittest
import tempfile
import os
import yaml
from unittest.mock import Mock, patch, MagicMock

from logger import RecoveryTrackerLogger
from database import TransactionDatabase
from alerts import AlertManager, ConsoleAlertChannel
from price_service import PriceService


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
        with patch('yaml.safe_load', side_effect=Exception("File not found")):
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
