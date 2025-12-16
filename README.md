# Unified Recovery Tracker

An advanced blockchain transaction monitoring system that tracks XLM (Stellar) and XRP (Ripple) transactions in real-time, alerting for high-value transfers that may require recovery assistance due to missing memos or destination tags.

## 🚀 Features

### Core Monitoring

- **Real-time Transaction Monitoring**: Watches XLM and XRP blockchains for new transactions
- **Configurable Alert Thresholds**: Set custom USD value thresholds for alerts
- **Recovery Detection**: Identifies transactions missing memos (XLM) or destination tags (XRP)

### Enhanced Architecture

- **Modular Design**: Separated concerns with dedicated services for logging, database, alerts, and pricing
- **Configuration Management**: YAML-based configuration for all settings
- **Persistent Storage**: SQLite database for transaction history and analytics
- **Comprehensive Logging**: Structured logging with file rotation and multiple levels

### Alert System

- **Multiple Channels**: Console, Email, and Webhook alerts
- **Customizable Templates**: HTML email alerts with transaction details
- **Test Functionality**: Built-in alert testing capabilities

### Reliability Features

- **Connection Health Monitoring**: Automatic reconnection on network failures
- **Price Updates**: Periodic cryptocurrency price updates from CoinGecko
- **Graceful Shutdown**: Proper cleanup on system termination
- **Error Handling**: Robust error handling with retry logic

## 📋 Requirements

- Python 3.8+
- Dependencies listed in `requirements.txt`

## 🛠️ Installation

1. **Clone or download the project files**

2. **Install dependencies:**

   ```bash
   pip install -r requirements.txt
   ```

3. **Configure the system** (optional):
   Edit `config.yaml` to customize settings like alert thresholds, API endpoints, and alert channels.

## ⚙️ Configuration

The system uses `config.yaml` for all configuration. Key sections:

### Monitoring Settings

```yaml
monitoring:
  alert_threshold_usd: 1000 # Alert threshold in USD
  price_update_interval: 300 # Price update interval (seconds)
  max_retry_attempts: 5 # Connection retry attempts
  retry_delay_seconds: 10 # Delay between retries
```

### Alert Configuration

```yaml
alerts:
  enabled: true
  channels: [console, email] # Enabled alert channels

  email:
    enabled: true
    smtp_server: 'smtp.gmail.com'
    smtp_port: 587
    username: 'your_email@gmail.com'
    password: 'your_app_password'
    recipients: ['alert@example.com']
```

### Exchange Addresses

```yaml
exchanges:
  xlm:
    address: 'GA5XIGA5C7QTPTWXQHY6MCJRMTRZDDRVZGQ6TJCKUOYILKVZFWDFTPL25'
    name: 'Stellar'
  xrp:
    address: 'rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh'
    name: 'Ripple'
```

## 🚀 Usage

### Basic Operation

```bash
python unified_recovery_tracker.py
```

### Testing Alerts

The system automatically tests alert channels on startup. To manually test:

```python
from alerts import get_alert_manager
manager = get_alert_manager()
manager.test_alerts()
```

### Running Tests

```bash
python -m unittest test_recovery_tracker.py
```

## 📊 Data Storage

Transactions are stored in `transactions.db` (SQLite) with the following information:

- Transaction hash, sender, receiver
- Amount, asset type, USD value
- Memo/destination tag status
- Timestamp and alert status

## 📝 Logging

Logs are written to `recovery_tracker.log` with rotation:

- Maximum file size: 10MB
- Backup count: 3 files
- Log levels: DEBUG, INFO, WARNING, ERROR

## 🔧 Architecture

### Core Components

1. **unified_recovery_tracker.py**: Main application and watcher classes
2. **logger.py**: Centralized logging system
3. **database.py**: Transaction persistence and analytics
4. **alerts.py**: Multi-channel alert system
5. **price_service.py**: Cryptocurrency price management
6. **config.yaml**: Configuration management

### Watcher Classes

- **BaseWatcher**: Abstract base class with common functionality
- **XLMWatcher**: Stellar network monitoring
- **XRPWatcher**: Ripple network monitoring

## 🚨 Alert Types

- **missing_memo**: XLM transactions without memos
- **missing_destination_tag**: XRP transactions without destination tags

## 🔍 Monitoring

The system monitors:

- Connection health with heartbeat checks
- Price update frequency
- Transaction processing rates
- Alert delivery success

## 🛡️ Error Handling

- Automatic reconnection on network failures
- Exponential backoff for API retries
- Graceful degradation when services are unavailable
- Comprehensive error logging

## 📈 Improvements Made

This version includes significant enhancements over the original:

1. **Configuration Management**: Moved from hard-coded values to YAML config
2. **Persistent Storage**: Added SQLite database for transaction history
3. **Enhanced Logging**: Structured logging with file rotation
4. **Multi-Channel Alerts**: Console, email, and webhook support
5. **Price Management**: Automatic price updates with caching
6. **Connection Resilience**: Auto-reconnection and health monitoring
7. **Modular Architecture**: Separated concerns into dedicated modules
8. **Type Hints**: Added comprehensive type annotations
9. **Unit Tests**: Added test coverage for critical components
10. **Documentation**: Comprehensive docstrings and README

## 🤝 Contributing

To extend the system:

1. Add new blockchain watchers by extending `BaseWatcher`
2. Implement new alert channels by extending `AlertChannel`
3. Add new configuration options to `config.yaml`
4. Write tests for new functionality

## 📄 License

This project is provided as-is for educational and monitoring purposes. Ensure compliance with blockchain network terms of service and applicable regulations.
