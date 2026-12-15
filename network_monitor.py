"""
Network congestion monitoring — periodically checks EVM chain gas prices
via free public RPC endpoints to detect congestion.
"""
import asyncio
import time
import logging

logger = logging.getLogger(__name__)

CHECK_INTERVAL = 300  # 5 minutes

# Free public RPC endpoints (no API key needed)
RPC_ENDPOINTS = {
    "ERC20": "https://eth.llamarpc.com",
    "ARB":   "https://arb1.arbitrum.io/rpc",
    "OP":    "https://mainnet.optimism.io",
    "BEP20": "https://bsc-dataseed1.binance.org",
    "MATIC": "",
    "AVAXC": "https://api.avax.network/ext/bc/C/rpc",
}

# Baseline gas prices in Gwei (approximate averages)
BASELINE_GAS = {
    "ERC20": 15,
    "ARB":   0.1,
    "OP":    0.001,
    "BEP20": 3,
    "MATIC": 30,
    "AVAXC": 25,
}


class NetworkCongestionMonitor:
    """Background task monitoring blockchain network congestion."""

    def __init__(self):
        self._status = {}  # {network: status_dict}
        self._task = None
        self._running = False
        self._session = None

        # Initialize with default status for all known networks
        for network in RPC_ENDPOINTS:
            self._status[network] = {
                'status': 'normal',
                'gas_price_gwei': None,
                'avg_gas_price_gwei': BASELINE_GAS.get(network),
                'last_check_at': 0,
            }

        # Also add non-EVM networks as always "normal"
        for net in ['SOL', 'TON', 'BTC', 'NEAR', 'ALGO', 'KAVA', 'TRC20']:
            self._status[net] = {
                'status': 'normal',
                'gas_price_gwei': None,
                'avg_gas_price_gwei': None,
                'last_check_at': 0,
            }

    def start(self):
        """Start the monitoring background task."""
        self._running = True
        self._task = asyncio.create_task(self._monitor_loop())
        logger.info("NetworkCongestionMonitor started.")

    async def stop(self):
        """Stop the monitor."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        if self._session and not self._session.closed:
            await self._session.close()
        logger.info("NetworkCongestionMonitor stopped.")

    async def _get_session(self):
        """Lazy-init aiohttp session."""
        if self._session is None or self._session.closed:
            import aiohttp
            self._session = aiohttp.ClientSession(
                timeout=aiohttp.ClientTimeout(total=10)
            )
        return self._session

    async def _monitor_loop(self):
        """Main loop — checks all EVM networks periodically."""
        while self._running:
            tasks = [
                self._check_network(network, rpc_url)
                for network, rpc_url in RPC_ENDPOINTS.items()
            ]
            await asyncio.gather(*tasks, return_exceptions=True)
            await asyncio.sleep(CHECK_INTERVAL)

    async def _check_network(self, network, rpc_url):
        """Check gas price for a single EVM network via JSON-RPC."""
        try:
            session = await self._get_session()
            payload = {
                "jsonrpc": "2.0",
                "method": "eth_gasPrice",
                "params": [],
                "id": 1
            }
            async with session.post(rpc_url, json=payload) as resp:
                if resp.status != 200:
                    logger.warning(f"RPC {network} returned status {resp.status}")
                    return

                data = await resp.json()
                hex_gas = data.get('result', '0x0')
                gas_wei = int(hex_gas, 16)
                gas_gwei = gas_wei / 1e9

            baseline = BASELINE_GAS.get(network, 15)
            ratio = gas_gwei / baseline if baseline > 0 else 1

            if ratio > 5:
                status = 'very_congested'
            elif ratio > 2:
                status = 'congested'
            else:
                status = 'normal'

            self._status[network] = {
                'status': status,
                'gas_price_gwei': round(gas_gwei, 3),
                'avg_gas_price_gwei': baseline,
                'last_check_at': time.time(),
            }

        except Exception as e:
            logger.warning(f"Failed to check {network} congestion: {e}")
            # Don't overwrite status on transient failure

    # ─── Public API ────────────────────────────────────────────────

    def get_network_congestion(self, network_name):
        """Get congestion status for a network."""
        # Normalize: try uppercase
        key = network_name.upper() if network_name else None
        from exchange import normalize_network_name
        normalized = normalize_network_name(network_name)
        if normalized:
            key_norm = normalized.upper()
            if key_norm in self._status:
                return self._status[key_norm]

        if key and key in self._status:
            return self._status[key]

        return {'status': 'normal', 'gas_price_gwei': None,
                'avg_gas_price_gwei': None, 'last_check_at': 0}

    def is_network_congested(self, network_name):
        """Quick check if a network is congested."""
        info = self.get_network_congestion(network_name)
        return info['status'] in ('congested', 'very_congested')

    def get_all_statuses(self):
        """Get status for all monitored networks."""
        return dict(self._status)

    def format_status_message(self):
        """Format a human-readable network status message for Telegram."""
        lines = ["🌐 <b>Статус сетей:</b>\n"]

        # Show EVM networks first (we have real data for these)
        for network in RPC_ENDPOINTS:
            st = self._status.get(network, {})
            status = st.get('status', 'normal')
            gas = st.get('gas_price_gwei')
            baseline = st.get('avg_gas_price_gwei')

            if status == 'very_congested':
                icon = "🔴"
                label = "Перегружена"
            elif status == 'congested':
                icon = "🟡"
                label = "Повышенная нагрузка"
            else:
                icon = "🟢"
                label = "Нормально"

            gas_text = f"{gas:.1f}" if gas is not None else "—"
            base_text = f"{baseline}" if baseline is not None else "—"

            lines.append(
                f"{icon} <b>{network}</b>: {label} | "
                f"Gas: {gas_text} Gwei (норма: {base_text})"
            )

        return "\n".join(lines)


# Global singleton
network_congestion_monitor = NetworkCongestionMonitor()
