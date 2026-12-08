// -------------------------------------------------------------------------------------------------
//  Copyright (C) 2015-2026 Nautech Systems Pty Ltd. All rights reserved.
//  https://nautechsystems.io
//
//  Licensed under the GNU Lesser General Public License Version 3.0 (the "License");
// -------------------------------------------------------------------------------------------------

//! Native bar subscriptions for broker feeds supplied by trusted Python transports.
use async_trait::async_trait;
use nautilus_common::{
    cache::CacheView,
    clients::DataClient,
    clock::Clock,
    factories::{ClientConfig, DataClientFactory},
    live::runner::get_data_event_sender,
    messages::{
        DataEvent,
        data::{SubscribeBars, UnsubscribeBars},
    },
};
use nautilus_core::python::{to_pyruntime_err, to_pyvalue_err};
use nautilus_model::{
    data::{Bar, Data},
    identifiers::{ClientId, InstrumentId, Venue},
    instruments::{Instrument, InstrumentAny},
    python::instruments::pyobject_to_instrument_any,
};
use nautilus_system::get_global_pyo3_registry;
use pyo3::prelude::*;
use std::{any::Any, cell::RefCell, fmt, rc::Rc};
use tokio::sync::mpsc::UnboundedSender;
/// Configuration for a trusted Python bar transport.
#[pyclass(module = "nautilus_trader.live", from_py_object)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.live")]
pub struct PythonBarDataClientConfig {
    instrument: InstrumentAny,
    transport: Py<PyAny>,
}

impl Clone for PythonBarDataClientConfig {
    fn clone(&self) -> Self {
        Python::attach(|py| Self {
            instrument: self.instrument.clone(),
            transport: self.transport.clone_ref(py),
        })
    }
}

impl fmt::Debug for PythonBarDataClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct(stringify!(PythonBarDataClientConfig))
            .field("instrument", &self.instrument.id())
            .finish_non_exhaustive()
    }
}

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PythonBarDataClientConfig {
    #[new]
    fn py_new(py: Python<'_>, instrument: Py<PyAny>, transport: Py<PyAny>) -> PyResult<Self> {
        Ok(Self {
            instrument: pyobject_to_instrument_any(py, instrument)?,
            transport,
        })
    }

    fn __repr__(&self) -> String {
        format!("{self:?}")
    }
}

impl ClientConfig for PythonBarDataClientConfig {
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// Constructs a native data client for a qualified instrument and bar transport.
#[pyclass(module = "nautilus_trader.live", from_py_object)]
#[derive(Clone, Debug, Default)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.live")]
pub struct PythonBarDataClientFactory;

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PythonBarDataClientFactory {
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
        "PYTHON_BARS"
    }
}

impl DataClientFactory for PythonBarDataClientFactory {
    fn create(
        &self,
        name: &str,
        config: &dyn ClientConfig,
        _cache: CacheView,
        _clock: Rc<RefCell<dyn Clock>>,
    ) -> anyhow::Result<Box<dyn DataClient>> {
        let config = config
            .as_any()
            .downcast_ref::<PythonBarDataClientConfig>()
            .ok_or_else(|| anyhow::anyhow!("Expected PythonBarDataClientConfig"))?
            .clone();
        Ok(Box::new(PythonBarDataClient {
            id: ClientId::from(name),
            config,
            connected: false,
        }))
    }
    fn name(&self) -> &str {
        "PYTHON_BARS"
    }
    fn config_type(&self) -> &str {
        "PythonBarDataClientConfig"
    }
}

/// Publishes complete bars on the native data queue for the assigned instrument.
#[pyclass(module = "nautilus_trader.live", skip_from_py_object)]
#[derive(Debug)]
#[pyo3_stub_gen::derive::gen_stub_pyclass(module = "nautilus_trader.live")]
pub struct PythonBarDataEventSink {
    id: InstrumentId,
    sender: UnboundedSender<DataEvent>,
}

#[pymethods]
#[pyo3_stub_gen::derive::gen_stub_pymethods]
impl PythonBarDataEventSink {
    fn bar(&self, bar: Bar) -> PyResult<()> {
        if bar.bar_type.instrument_id() != self.id {
            return Err(to_pyvalue_err("Bar belongs to a different instrument"));
        }
        self.sender
            .send(DataEvent::Data(Data::Bar(bar)))
            .map_err(to_pyruntime_err)
    }
}

struct PythonBarDataClient {
    id: ClientId,
    config: PythonBarDataClientConfig,
    connected: bool,
}
#[async_trait(?Send)]
impl DataClient for PythonBarDataClient {
    fn client_id(&self) -> ClientId {
        self.id
    }
    fn venue(&self) -> Option<Venue> {
        Some(self.config.instrument.id().venue)
    }
    fn start(&mut self) -> anyhow::Result<()> {
        Ok(())
    }
    fn stop(&mut self) -> anyhow::Result<()> {
        self.connected = false;
        Python::attach(|py| self.config.transport.call_method0(py, "stop"))?;
        Ok(())
    }
    fn reset(&mut self) -> anyhow::Result<()> {
        self.stop()
    }
    fn dispose(&mut self) -> anyhow::Result<()> {
        self.stop()
    }
    fn is_connected(&self) -> bool {
        self.connected
    }
    fn is_disconnected(&self) -> bool {
        !self.connected
    }
    async fn connect(&mut self) -> anyhow::Result<()> {
        let sender = get_data_event_sender();
        sender
            .send(DataEvent::Instrument(self.config.instrument.clone()))
            .map_err(|_| anyhow::anyhow!("Native data queue is closed"))?;
        let sink = PythonBarDataEventSink {
            id: self.config.instrument.id(),
            sender,
        };
        Python::attach(|py| self.config.transport.call_method1(py, "start", (sink,)))?;
        self.connected = true;
        Ok(())
    }
    async fn disconnect(&mut self) -> anyhow::Result<()> {
        self.stop()
    }
    fn subscribe_bars(&mut self, cmd: SubscribeBars) -> anyhow::Result<()> {
        anyhow::ensure!(
            cmd.bar_type.instrument_id() == self.config.instrument.id(),
            "Unassigned instrument"
        );
        Python::attach(|py| {
            self.config
                .transport
                .call_method1(py, "subscribe", (cmd.bar_type.to_string(),))
        })?;
        Ok(())
    }
    fn unsubscribe_bars(&mut self, cmd: &UnsubscribeBars) -> anyhow::Result<()> {
        Python::attach(|py| {
            self.config
                .transport
                .call_method1(py, "unsubscribe", (cmd.bar_type.to_string(),))
        })?;
        Ok(())
    }
}
#[expect(clippy::needless_pass_by_value)]
fn extract_config(py: Python<'_>, value: Py<PyAny>) -> PyResult<Box<dyn ClientConfig>> {
    value
        .extract::<PythonBarDataClientConfig>(py)
        .map(|config| Box::new(config) as Box<dyn ClientConfig>)
        .map_err(Into::into)
}

#[expect(clippy::needless_pass_by_value)]
fn extract_factory(py: Python<'_>, value: Py<PyAny>) -> PyResult<Box<dyn DataClientFactory>> {
    value
        .extract::<PythonBarDataClientFactory>(py)
        .map(|factory| Box::new(factory) as Box<dyn DataClientFactory>)
        .map_err(Into::into)
}

pub(super) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PythonBarDataClientConfig>()?;
    m.add_class::<PythonBarDataClientFactory>()?;
    m.add_class::<PythonBarDataEventSink>()?;
    let registry = get_global_pyo3_registry();
    registry
        .register_factory_extractor("PYTHON_BARS".to_string(), extract_factory)
        .map_err(to_pyruntime_err)?;
    registry
        .register_config_extractor("PythonBarDataClientConfig".to_string(), extract_config)
        .map_err(to_pyruntime_err)?;
    Ok(())
}
