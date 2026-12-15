"""
Exchange health monitoring — periodically checks API availability,
deposit/withdrawal global status, and response latency for each exchange.
"""
import asyncio
import time
import logging
import ccxt

logger = logging.getLogger(__name__)

CHECK_INTERVAL = 60  # seconds between health checks


class ExchangeStatusMonitor:
    """Background task that monitors exchange heath."""

    def __init__(self):
        self._exchanges = {}        # {name: ccxt exchange instance}
        self._status = {}           # {name: status_dict}
        self._task = None
        self._running = False

    def set_exchanges(self, exchanges: dict):
        """Set the ccxt exchange instances to monitor."""
        self._exchanges = exchanges
        for name in exchanges:
            self._status[name] = {
                'is_api_healthy': True,
                'deposit_global_status': 'ok',
                'withdraw_global_status': 'ok',
                'response_time_ms': 0,
                'last_check_at': 0,
                'error_message': None,
            }

    def start(self):
        """Start the monitoring background task."""
        self._running = True
        self._task = asyncio.create_task(self._monitor_loop())
        logger.info("ExchangeStatusMonitor started.")

    async def stop(self):
        """Stop the monitor."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info("ExchangeStatusMonitor stopped.")

    async def _monitor_loop(self):
        """Main loop — checks all exchanges periodically."""
        while self._running:
            tasks = [
                self._check_exchange(name, ex)
                for name, ex in self._exchanges.items()
            ]
            await asyncio.gather(*tasks, return_exceptions=True)
            await asyncio.sleep(CHECK_INTERVAL)

    async def _check_exchange(self, name, exchange):
        """Check a single exchange's health."""
        status = self._status[name]
        try:
            start = time.time()
            # Use a lightweight call: fetch BTC/USDT ticker
            await asyncio.to_thread(exchange.fetch_ticker, 'BTC/USDT')
            elapsed_ms = int((time.time() - start) * 1000)

            status['is_api_healthy'] = True
            status['response_time_ms'] = elapsed_ms
            status['error_message'] = None
            status['last_check_at'] = time.time()

            # Try to get exchange-level status (not all exchanges support this)
            try:
                ex_status = await asyncio.to_thread(exchange.fetch_status)
                if ex_status:
                    st = ex_status.get('status', 'ok')
                    if st in ('maintenance', 'error', 'shutdown'):
                        status['deposit_global_status'] = 'down'
                        status['withdraw_global_status'] = 'down'
                    else:
                        status['deposit_global_status'] = 'ok'
                        status['withdraw_global_status'] = 'ok'
            except (AttributeError, ccxt.ExchangeError, ccxt.NotSupported):
                # Not all exchanges implement fetch_status
                pass

            # Check response time degradation
            if elapsed_ms > 10000:
                status['deposit_global_status'] = 'degraded'
                status['withdraw_global_status'] = 'degraded'

        except ccxt.ExchangeNotAvailable as e:
            status['is_api_healthy'] = False
            status['deposit_global_status'] = 'down'
            status['withdraw_global_status'] = 'down'
            status['error_message'] = str(e)[:200]
            status['last_check_at'] = time.time()
            logger.warning(f"Exchange {name} is unavailable: {e}")

        except ccxt.DDoSProtection:
            status['is_api_healthy'] = True  # API works but we're rate-limited
            status['response_time_ms'] = -1
            status['error_message'] = 'rate limited'
            status['last_check_at'] = time.time()

        except Exception as e:
            status['is_api_healthy'] = False
            status['error_message'] = str(e)[:200]
            status['last_check_at'] = time.time()
            logger.error(f"Error checking {name}: {e}")

    # ─── Public API ────────────────────────────────────────────────

    def get_exchange_health(self, exchange_name):
        """Get health status dict for an exchange."""
        return self._status.get(exchange_name, {
            'is_api_healthy': False,
            'deposit_global_status': 'unknown',
            'withdraw_global_status': 'unknown',
            'response_time_ms': 0,
            'error_message': 'Not monitored',
        })

    def is_exchange_healthy(self, exchange_name):
        """Quick check if exchange is healthy."""
        st = self._status.get(exchange_name)
        if st is None:
            return True  # assume healthy if not monitored
        return st['is_api_healthy']

    def get_all_statuses(self):
        """Get health status for all monitored exchanges."""
        return dict(self._status)

    def format_status_message(self):
        """Format a human-readable status message for Telegram."""
        lines = ["📡 <b>Статус бирж:</b>\n"]
        for name, st in self._status.items():
            if st['is_api_healthy']:
                if st.get('response_time_ms', 0) > 5000:
                    icon = "⚠️"
                else:
                    icon = "✅"
            else:
                icon = "❌"

            dep_icon = "✅" if st['deposit_global_status'] == 'ok' else ("⚠️" if st['deposit_global_status'] == 'degraded' else "❌")
            with_icon = "✅" if st['withdraw_global_status'] == 'ok' else ("⚠️" if st['withdraw_global_status'] == 'degraded' else "❌")

            rt = st.get('response_time_ms', 0)
            rt_text = f"{rt}ms" if rt >= 0 else "—"

            lines.append(
                f"{icon} <b>{name}</b> — API: {rt_text} | "
                f"Ввод: {dep_icon} | Вывод: {with_icon}"
            )
            if st.get('error_message'):
                lines.append(f"    └ {st['error_message']}")

        return "\n".join(lines)


# Global singleton
exchange_status_monitor = ExchangeStatusMonitor()
