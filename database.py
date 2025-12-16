import sqlite3
import threading
from contextlib import contextmanager
from datetime import datetime, timedelta
from typing import List, Dict, Any, Optional

import yaml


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
