#!/usr/bin/env python3
"""
Unified Recovery Tracker - Advanced Blockchain Transaction Monitoring System

This system monitors XLM (Stellar) and XRP (Ripple) blockchains for high-value transactions
that may require recovery assistance due to missing memos or destination tags.

Features:
- Real-time transaction monitoring
- Configurable alert thresholds
- Multiple alert channels (console, email, webhook)
- Persistent transaction storage
- Automatic price updates
- Comprehensive logging
- Connection health monitoring
- Graceful error handling

Author: Recovery Tracker System
"""

import abc
import asyncio
import threading
import time
import signal
import sys
from abc import ABC, abstractmethod
from typing import Dict, Any, Optional

import yaml
from stellar_sdk import Server
from xrpl.clients import WebsocketClient
from xrpl.models.requests import Subscribe

from logger import get_logger, log_transaction, log_alert, log_error
from database import get_database
from alerts import get_alert_manager
from price_service import get_price_service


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
                # Try to reconnect if heartbeat is missed
                if current_time - self.last_heartbeat > self.heartbeat_interval * 3:
                    self.logger.error(f"{self.chain_name} connection appears dead, attempting reconnection")
                    self.connected = False
                    break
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
        self.websocket_urls = [self.api_config.get('websocket_url', 'wss://s1.ripple.com/')]
        self.websocket_urls.extend(self.api_config.get('fallback_urls', []))
        self.websocket_timeout = self.api_config.get('websocket_timeout', 20)
        self.client = None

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
        """Monitor Ripple network for transactions with fallback server support."""
        async def try_connect_and_monitor(url: str) -> bool:
            """Try to connect to a specific WebSocket URL and monitor."""
            try:
                self.logger.info(f"Attempting to connect to Ripple server: {url}")
                self.client = WebsocketClient(url)

                # Use async context manager for proper connection handling
                async with self.client as client:
                    self.logger.info(f"Successfully connected to {url}")

                    # Test connection with a simple request first
                    from xrpl.models.requests import ServerInfo
                    server_info = ServerInfo()
                    response = await client.request(server_info)
                    self.logger.info(f"Server info received: {response.result.get('info', {}).get('server_state', 'unknown')}")

                    subscribe_request = Subscribe(streams=["transactions"])
                    await client.send(subscribe_request)
                    self.logger.info(f"Subscribed to transactions on {url}")

                    # Listen for messages asynchronously
                    async for message in client:
                        self._update_heartbeat()

                        if message.get('type') == 'transaction':
                            tx = message.get('transaction', {})
                            self.process_transaction(tx)

                return True

            except Exception as e:
                log_error('XRP', 'websocket_error', f'WebSocket error on {url}: {e}', e)
                return False

        async def run_with_fallback():
            """Try connecting to servers in sequence until one works."""
            for url in self.websocket_urls:
                self.logger.info(f"Trying Ripple server: {url}")
                try:
                    success = await try_connect_and_monitor(url)
                    if success:
                        return  # Successfully connected and monitoring
                except Exception as e:
                    self.logger.warning(f"Failed to connect to {url}: {e}")
                    continue

            # If we get here, all servers failed
            raise Exception(f"All Ripple WebSocket servers failed: {self.websocket_urls}")

        try:
            # Run the async monitoring in a new event loop
            asyncio.run(run_with_fallback())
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
