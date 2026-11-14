# -------------------------------------------------------------------------------------------------
#  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
#  https://nautechsystems.io
#
#  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
# -------------------------------------------------------------------------------------------------
"""Account isolation and lifecycle at the native Python execution boundary."""

import asyncio
import json
import time

import pytest

from nautilus_trader.common import Environment
from nautilus_trader.live import LiveNode
from nautilus_trader.live import PythonExecutionClientConfig
from nautilus_trader.live import PythonExecutionClientFactory
from nautilus_trader.model import AccountBalance
from nautilus_trader.model import AccountId
from nautilus_trader.model import Money
from nautilus_trader.model import InstrumentId
from nautilus_trader.model import PositionSide
from nautilus_trader.model import PositionStatusReport
from nautilus_trader.model import Quantity
from nautilus_trader.model import TraderId
from nautilus_trader.model import Venue


class Transport:
    def __init__(self):
        self.connected = False
        self.started = False
        self.stopped = False
        self.context = None
        self.sink = None
        self.reports = []

    def start(self, context, sink):
        self.context = json.loads(context)
        self.sink = sink
        self.started = True

    def connect(self, request):
        assert json.loads(request) == {}
        total, locked, free = [
            Money.from_str(value) for value in ("100000 USD", "10000 USD", "90000 USD")
        ]
        self.sink.account_state([AccountBalance(total, locked, free)], [], time.time_ns())
        self.connected = True
        return True

    def disconnect(self, request):
        assert json.loads(request) == {}
        self.connected = False
        return True

    def stop(self):
        self.connected = False
        self.stopped = True

    def generate_order_status_reports(self, request):
        self.reports.append(json.loads(request))
        return []

    def generate_fill_reports(self, request):
        self.reports.append(json.loads(request))
        return []

    def generate_position_status_reports(self, request):
        self.reports.append(json.loads(request))
        return []


@pytest.mark.asyncio
async def test_native_transport_lifecycle_publishes_account_on_event_loop():
    transport = Transport()
    config = PythonExecutionClientConfig(AccountId("IBKR-DU1"), Venue("ALPACA"), transport)
    node = (
        LiveNode.builder("PYTHON-EXECUTION", TraderId("PYTHON-001"), Environment.LIVE)
        .with_reconciliation(reconciliation=True)
        .with_timeout_connection(3)
        .with_timeout_reconciliation(3)
        .with_timeout_portfolio(0)
        .with_timeout_disconnection_secs(1)
        .with_delay_post_stop_secs(0)
        .with_delay_shutdown_secs(0)
        .add_exec_client(None, PythonExecutionClientFactory(), config)
        .build()
    )
    cache, handle = node.cache, node.handle()
    task = asyncio.create_task(node.run_async())
    try:
        async with asyncio.timeout(5):
            while cache.account(AccountId("IBKR-DU1")) is None:
                await asyncio.sleep(0.01)
        assert transport.started
        assert transport.context["account_id"] == "IBKR-DU1"
        assert transport.context["venue"] == "ALPACA"
        assert str(cache.account(AccountId("IBKR-DU1")).balance_total()) == "100000.00 USD"
        assert cache.account(AccountId("IBKR-DU2")) is None
        report = PositionStatusReport(
            AccountId("IBKR-DU2"),
            InstrumentId.from_str("QQQ.ALPACA"),
            PositionSide.LONG,
            Quantity.from_int(1),
            time.time_ns(),
            time.time_ns(),
        )
        with pytest.raises(ValueError, match="another account"):
            transport.sink.position_report(report)
        assert "Transport" not in repr(config)
    finally:
        handle.stop()
        async with asyncio.timeout(10):
            await task
    assert transport.stopped
    assert not transport.connected
    assert len(transport.reports) >= 2
