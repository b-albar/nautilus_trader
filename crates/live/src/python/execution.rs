// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
// -------------------------------------------------------------------------------------------------

//! A native execution-client boundary for Python broker transports.
//!
//! Transports enqueue commands and return complete reconciliation reports. Broker callbacks
//! publish typed model events through the native execution queue; they never mutate the cache.

use std::{any::Any, fmt};

use async_trait::async_trait;
use nautilus_common::{
    cache::CacheView,
    clients::ExecutionClient,
    factories::{ClientConfig, ExecutionClientFactory},
    live::runner::get_exec_event_sender,
    messages::execution::{
        BatchCancelOrders, CancelAllOrders, CancelOrder, GenerateFillReports,
        GenerateOrderStatusReport, GenerateOrderStatusReports, GeneratePositionStatusReports,
        ModifyOrder, QueryAccount, QueryOrder, SubmitOrder, SubmitOrderList,
    },
};
use nautilus_core::{
    Params, UnixNanos,
    python::{to_pyruntime_err, to_pyvalue_err},
    time::get_atomic_clock_realtime,
};
use nautilus_model::{
    accounts::AccountAny,
    enums::{AccountType, LiquiditySide, OmsType},
    identifiers::{AccountId, ClientId, TraderId, Venue},
    instruments::{Instrument, InstrumentAny},
    python::events::order::pyobject_to_order_event,
    reports::{FillReport, OrderStatusReport, PositionStatusReport},
    types::{AccountBalance, Currency, MarginBalance, Money, Price, Quantity},
};
use nautilus_system::get_global_pyo3_registry;
use pyo3::prelude::*;
use serde::Serialize;

use crate::{ExecutionClientCore, ExecutionEventEmitter};

/// Configuration for a trusted Python broker transport.
#[pyclass(module = "nautilus_trader.live", from_py_object)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.live")]
pub struct PythonExecutionClientConfig {
    account_id: AccountId,
    venue: Venue,
    transport: Py<PyAny>,
}

impl Clone for PythonExecutionClientConfig {
    fn clone(&self) -> Self {
        Python::attach(|py| Self {
            account_id: self.account_id,
            venue: self.venue,
            transport: self.transport.clone_ref(py),
        })
    }
}

impl fmt::Debug for PythonExecutionClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(PythonExecutionClientConfig))
            .field("account_id", &self.account_id)
            .field("venue", &self.venue)
            .finish_non_exhaustive()
    }
}

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PythonExecutionClientConfig {
    #[new]
    fn py_new(account_id: AccountId, venue: Venue, transport: Py<PyAny>) -> Self {
        Self {
            account_id,
            venue,
            transport,
        }
    }

    fn __repr__(&self) -> String {
        format!("{self:?}")
    }
}

impl ClientConfig for PythonExecutionClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Constructs a native execution client backed by a Python transport.
#[pyclass(module = "nautilus_trader.live", from_py_object)]
#[derive(Clone, Debug, Default)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.live")]
pub struct PythonExecutionClientFactory;

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PythonExecutionClientFactory {
    #[new]
    fn py_new() -> Self {
        Self
    }

    #[pyo3(name = "name")]
    #[expect(
        clippy::unused_self,
        reason = "Python factory interface uses an instance method"
    )]
    fn py_name(&self) -> &'static str {
        "PYTHON"
    }
}

impl ExecutionClientFactory for PythonExecutionClientFactory {
    fn create(
        &self,
        trader_id: TraderId,
        name: &str,
        config: &dyn ClientConfig,
        cache: CacheView,
    ) -> anyhow::Result<Box<dyn ExecutionClient>> {
        let config = config
            .as_any()
            .downcast_ref::<PythonExecutionClientConfig>()
            .ok_or_else(|| anyhow::anyhow!("Expected PythonExecutionClientConfig"))?
            .clone();
        let core = ExecutionClientCore::new(
            trader_id,
            ClientId::from(name),
            config.venue,
            OmsType::Netting,
            config.account_id,
            AccountType::Margin,
            Some(Currency::USD()),
            cache,
        );
        let emitter = ExecutionEventEmitter::new(
            get_atomic_clock_realtime(),
            trader_id,
            config.account_id,
            AccountType::Margin,
            Some(Currency::USD()),
        );
        Ok(Box::new(PythonExecutionClient {
            core,
            transport: config.transport,
            emitter,
            started: false,
        }))
    }

    fn name(&self) -> &'static str {
        "PYTHON"
    }
    fn config_type(&self) -> &'static str {
        "PythonExecutionClientConfig"
    }
}

/// Thread-safe, account-bound publication into the native execution queue.
#[pyclass(module = "nautilus_trader.live", skip_from_py_object)]
#[derive(Clone, Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.live")]
pub struct PythonExecutionEventSink {
    emitter: ExecutionEventEmitter,
}

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PythonExecutionEventSink {
    fn order_event(&self, py: Python<'_>, event: Py<PyAny>) -> PyResult<()> {
        let event = pyobject_to_order_event(py, event)?;

        if event.trader_id() != self.emitter.trader_id()
            || event
                .account_id()
                .is_some_and(|account| account != self.emitter.account_id())
        {
            return Err(to_pyvalue_err("Execution event belongs to another client"));
        }
        self.emitter
            .try_send_order_event(event)
            .map_err(to_pyruntime_err)
    }

    #[pyo3(signature = (balances, margins, ts_event, info_json=None))]
    fn account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        ts_event: u64,
        info_json: Option<&str>,
    ) -> PyResult<()> {
        let info = info_json
            .map(serde_json::from_str::<Params>)
            .transpose()
            .map_err(|_| to_pyvalue_err("Invalid account metadata"))?;
        self.emitter
            .try_emit_account_state(balances, margins, true, UnixNanos::from(ts_event), info)
            .map_err(to_pyruntime_err)
    }

    fn order_report(&self, report: OrderStatusReport) -> PyResult<()> {
        self.check_account(report.account_id)?;
        self.emitter.send_order_status_report(report);
        Ok(())
    }

    fn fill_report(&self, report: FillReport) -> PyResult<()> {
        self.check_account(report.account_id)?;
        self.emitter.send_fill_report(report);
        Ok(())
    }

    fn position_report(&self, report: PositionStatusReport) -> PyResult<()> {
        self.check_account(report.account_id)?;
        self.emitter.send_position_report(report);
        Ok(())
    }
}

impl PythonExecutionEventSink {
    fn check_account(&self, account: AccountId) -> PyResult<()> {
        if account != self.emitter.account_id() {
            return Err(to_pyvalue_err(
                "Execution report belongs to another account",
            ));
        }
        Ok(())
    }
}

struct PythonExecutionClient {
    core: ExecutionClientCore,
    transport: Py<PyAny>,
    emitter: ExecutionEventEmitter,
    started: bool,
}

impl fmt::Debug for PythonExecutionClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(PythonExecutionClient))
            .field("core", &self.core)
            .finish_non_exhaustive()
    }
}

impl PythonExecutionClient {
    fn command(&self, method: &str, command: &impl Serialize) -> anyhow::Result<()> {
        let payload = serde_json::to_string(command)?;
        Python::attach(|py| {
            self.transport
                .call_method1(py, method, (payload,))
                .map(|_| ())
        })
        .map_err(|_| anyhow::anyhow!("Python broker transport rejected {method}"))
    }

    async fn request(
        &self,
        method: &'static str,
        command: &impl Serialize,
    ) -> anyhow::Result<Py<PyAny>> {
        let payload = serde_json::to_string(command)?;
        let transport = Python::attach(|py| self.transport.clone_ref(py));
        tokio::task::spawn_blocking(move || {
            Python::attach(|py| transport.call_method1(py, method, (payload,)))
        })
        .await?
        .map_err(|_| anyhow::anyhow!("Python broker transport failed {method}"))
    }

    fn check_reports<T>(
        &self,
        reports: Vec<T>,
        account: impl Fn(&T) -> AccountId,
    ) -> anyhow::Result<Vec<T>> {
        anyhow::ensure!(
            reports
                .iter()
                .all(|report| account(report) == self.core.account_id),
            "Broker reconciliation returned another account"
        );
        Ok(reports)
    }
}

#[async_trait(?Send)]
impl ExecutionClient for PythonExecutionClient {
    fn is_connected(&self) -> bool {
        self.core.is_connected()
            && Python::attach(|py| {
                self.transport
                    .getattr(py, "connected")
                    .and_then(|value| value.extract::<bool>(py))
                    .unwrap_or(false)
            })
    }
    fn client_id(&self) -> ClientId {
        self.core.client_id
    }
    fn account_id(&self) -> AccountId {
        self.core.account_id
    }
    fn venue(&self) -> Venue {
        self.core.venue
    }
    fn handles_order_venue(&self, venue: Venue) -> bool {
        venue == self.core.venue
    }
    fn oms_type(&self) -> OmsType {
        self.core.oms_type
    }
    fn get_account(&self) -> Option<AccountAny> {
        self.core.cache().account_owned(&self.core.account_id)
    }
    fn generate_account_state(
        &self,
        balances: Vec<AccountBalance>,
        margins: Vec<MarginBalance>,
        reported: bool,
        ts_event: UnixNanos,
        info: Option<Params>,
    ) -> anyhow::Result<()> {
        self.emitter
            .try_emit_account_state(balances, margins, reported, ts_event, info)
    }

    fn start(&mut self) -> anyhow::Result<()> {
        if self.started {
            return Ok(());
        }
        self.emitter.set_sender(get_exec_event_sender());
        let context = serde_json::json!({"trader_id": self.core.trader_id,
            "account_id": self.core.account_id, "client_id": self.core.client_id,
            "venue": self.core.venue})
        .to_string();
        let sink = PythonExecutionEventSink {
            emitter: self.emitter.clone(),
        };
        Python::attach(|py| {
            self.transport
                .call_method1(py, "start", (context, sink))
                .map(|_| ())
        })
        .map_err(|_| anyhow::anyhow!("Python broker transport failed to start"))?;
        self.started = true;
        Ok(())
    }

    fn stop(&mut self) -> anyhow::Result<()> {
        if !self.started {
            return Ok(());
        }
        self.started = false;
        self.core.set_disconnected();
        Python::attach(|py| self.transport.call_method0(py, "stop").map(|_| ()))
            .map_err(|_| anyhow::anyhow!("Python broker transport failed to stop"))
    }

    async fn connect(&mut self) -> anyhow::Result<()> {
        if self.core.is_connected() {
            return Ok(());
        }
        let result = self.request("connect", &serde_json::json!({})).await?;
        let connected: bool = Python::attach(|py| result.extract(py))?;
        anyhow::ensure!(
            connected,
            "Python broker transport did not confirm connection"
        );
        self.core.set_connected();
        Ok(())
    }

    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.core.set_disconnected();
        let result = self.request("disconnect", &serde_json::json!({})).await?;
        let disconnected: bool = Python::attach(|py| result.extract(py))?;
        anyhow::ensure!(
            disconnected,
            "Python broker transport did not confirm disconnection"
        );
        Ok(())
    }

    fn submit_order(&self, cmd: SubmitOrder) -> anyhow::Result<()> {
        self.command("submit_order", &cmd)
    }
    fn submit_order_list(&self, cmd: SubmitOrderList) -> anyhow::Result<()> {
        self.command("submit_order_list", &cmd)
    }
    fn modify_order(&self, cmd: ModifyOrder) -> anyhow::Result<()> {
        self.command("modify_order", &cmd)
    }
    fn cancel_order(&self, cmd: CancelOrder) -> anyhow::Result<()> {
        self.command("cancel_order", &cmd)
    }
    fn cancel_all_orders(&self, cmd: CancelAllOrders) -> anyhow::Result<()> {
        self.command("cancel_all_orders", &cmd)
    }
    fn batch_cancel_orders(&self, cmd: BatchCancelOrders) -> anyhow::Result<()> {
        self.command("batch_cancel_orders", &cmd)
    }
    fn query_account(&self, cmd: QueryAccount) -> anyhow::Result<()> {
        self.command("query_account", &cmd)
    }
    fn query_order(&self, cmd: QueryOrder) -> anyhow::Result<()> {
        self.command("query_order", &cmd)
    }

    fn calculate_commission(
        &self,
        instrument: &InstrumentAny,
        last_qty: Quantity,
        last_px: Price,
        liquidity_side: LiquiditySide,
    ) -> anyhow::Result<Option<Money>> {
        Python::attach(|py| -> PyResult<Option<Money>> {
            self.transport
                .call_method1(
                    py,
                    "calculate_commission",
                    (
                        instrument.id().to_string(),
                        last_qty.to_string(),
                        last_px.to_string(),
                        liquidity_side.to_string(),
                    ),
                )?
                .extract::<Option<Money>>(py)
                .map_err(Into::into)
        })
        .map_err(|_| {
            anyhow::anyhow!("Python broker transport cannot verify the inferred-fill commission")
        })
    }

    async fn generate_order_status_report(
        &self,
        cmd: &GenerateOrderStatusReport,
    ) -> anyhow::Result<Option<OrderStatusReport>> {
        let response = self.request("generate_order_status_report", cmd).await?;
        let result: Option<OrderStatusReport> =
            Python::attach(|py| response.extract(py).map_err(PyErr::from))?;
        anyhow::ensure!(
            result
                .as_ref()
                .is_none_or(|report| report.account_id == self.core.account_id),
            "Broker reconciliation returned another account"
        );
        Ok(result)
    }

    async fn generate_order_status_reports(
        &self,
        cmd: &GenerateOrderStatusReports,
    ) -> anyhow::Result<Vec<OrderStatusReport>> {
        let response = self.request("generate_order_status_reports", cmd).await?;
        let reports: Vec<OrderStatusReport> = Python::attach(|py| response.extract(py))?;
        self.check_reports(reports, |report: &OrderStatusReport| report.account_id)
    }

    async fn generate_fill_reports(
        &self,
        cmd: GenerateFillReports,
    ) -> anyhow::Result<Vec<FillReport>> {
        let response = self.request("generate_fill_reports", &cmd).await?;
        let reports: Vec<FillReport> = Python::attach(|py| response.extract(py))?;
        self.check_reports(reports, |report: &FillReport| report.account_id)
    }

    async fn generate_position_status_reports(
        &self,
        cmd: &GeneratePositionStatusReports,
    ) -> anyhow::Result<Vec<PositionStatusReport>> {
        let response = self
            .request("generate_position_status_reports", cmd)
            .await?;
        let reports: Vec<PositionStatusReport> = Python::attach(|py| response.extract(py))?;
        self.check_reports(reports, |report: &PositionStatusReport| report.account_id)
    }
}

#[expect(clippy::needless_pass_by_value)]
fn extract_config(py: Python<'_>, value: Py<PyAny>) -> PyResult<Box<dyn ClientConfig>> {
    value
        .extract::<PythonExecutionClientConfig>(py)
        .map(|config| Box::new(config) as Box<dyn ClientConfig>)
        .map_err(Into::into)
}

#[expect(clippy::needless_pass_by_value)]
fn extract_factory(py: Python<'_>, value: Py<PyAny>) -> PyResult<Box<dyn ExecutionClientFactory>> {
    value
        .extract::<PythonExecutionClientFactory>(py)
        .map(|factory| Box::new(factory) as Box<dyn ExecutionClientFactory>)
        .map_err(Into::into)
}

pub(super) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PythonExecutionClientConfig>()?;
    m.add_class::<PythonExecutionClientFactory>()?;
    m.add_class::<PythonExecutionEventSink>()?;
    let registry = get_global_pyo3_registry();
    registry
        .register_exec_factory_extractor("PYTHON".to_string(), extract_factory)
        .map_err(to_pyruntime_err)?;
    registry
        .register_config_extractor("PythonExecutionClientConfig".to_string(), extract_config)
        .map_err(to_pyruntime_err)?;
    Ok(())
}
