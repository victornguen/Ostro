//! Runs tasks next to the control plane.

mod agent;
mod execute;
mod facade;
mod host;
mod spool;
#[cfg(test)]
mod testing;

use std::fs::OpenOptions;
use std::path::PathBuf;
use std::pin::Pin;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, bail};

use crate::agent::{Agent, Config, LONGEST_STOP_AFTER};
use crate::execute::{Executor, remove_wait_files};
use crate::facade::Facade;
use crate::host::{Host, Settings};
use crate::spool::Spool;

const USAGE: &str = "ostro-agent takes no arguments, only environment variables:
  OSTRO_SERVERS         http://127.0.0.1:7400   all nodes of the control plane, separated by commas
  OSTRO_WORKER          agent                   name; a suffix makes it unique for each start
  OSTRO_GROUP           default                 worker group
  OSTRO_CAPACITY        16                      how many tasks may run at once
  OSTRO_AGENT_DIR       required                results that are not delivered yet; one agent per directory
  OSTRO_STOP_AFTER_S    600                     stop tasks after this long without the control plane, at most 600
  OSTRO_DAGS            required                directory with the DAG files
  OSTRO_PYTHON          python3                 interpreter with the Task SDK and what the DAGs need
  OSTRO_PRELOAD                                 modules to import once instead of in every task, separated by commas
  OSTRO_STUB_MS                                 only pretend to run tasks, each for this long
  OSTRO_STUB_LOG                                file to which pretended starts and ends are appended
Tasks inherit the environment: connections and variables can come from AIRFLOW_CONN_* and AIRFLOW_VAR_*, or from any
secrets backend that is configured with AIRFLOW__SECRETS__*.";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).init();
    if std::env::args().len() > 1 {
        bail!(USAGE);
    }
    let directory = PathBuf::from(std::env::var("OSTRO_AGENT_DIR").context(USAGE)?);
    let stop_after = Duration::from_secs(number("OSTRO_STOP_AFTER_S", LONGEST_STOP_AFTER.as_secs())?);
    if stop_after > LONGEST_STOP_AFTER {
        bail!("OSTRO_STOP_AFTER_S must not exceed {}", LONGEST_STOP_AFTER.as_secs());
    }
    let started = SystemTime::now().duration_since(UNIX_EPOCH)?.as_micros();
    let config = Config {
        servers: text("OSTRO_SERVERS", "http://127.0.0.1:7400").split(',').map(str::to_owned).collect(),
        name: format!("{}.{started}.{}", text("OSTRO_WORKER", "agent"), std::process::id()),
        group: text("OSTRO_GROUP", "default"),
        capacity: u32::try_from(number("OSTRO_CAPACITY", 16)?)?,
        stop_after,
    };
    // Waits up to minutes for the processes of an earlier agent, which must not hold up a runtime thread.
    let spool = {
        let (directory, name) = (directory.clone(), config.name.clone());
        tokio::task::spawn_blocking(move || Spool::open(&directory, &name)).await??
    };
    let mut died: Pin<Box<dyn Future<Output = anyhow::Error>>> = Box::pin(std::future::pending());
    let executor = if std::env::var_os("OSTRO_STUB_MS").is_some() {
        let log = std::env::var("OSTRO_STUB_LOG").ok();
        let log = log.map(|path| OpenOptions::new().create(true).append(true).open(path)).transpose()?;
        Executor::Stub { lasts: Duration::from_millis(number("OSTRO_STUB_MS", 0)?), log }
    } else {
        let preload = text("OSTRO_PRELOAD", "").split(',').map(str::trim).map(str::to_owned).collect::<Vec<_>>();
        let settings = Settings {
            python: text("OSTRO_PYTHON", "python3"),
            dags: PathBuf::from(std::env::var("OSTRO_DAGS").context(USAGE)?),
            preload: preload.into_iter().filter(|name| !name.is_empty()).collect(),
        };
        let logs = std::path::absolute(directory.join("logs"))?;
        remove_wait_files(&logs)?; // the processes that read them are gone, see `Spool::open`
        let (host, host_died) = Host::start(&settings, &directory).await?;
        let (facade, server) = Facade::start(&config.servers).await?;
        died = Box::pin(async move {
            tokio::select! {
                reason = host_died => reason,
                ended = server => anyhow::anyhow!("the Execution API server ended: {ended:?}"),
            }
        });
        Executor::Python { host, facade, logs }
    };
    tokio::select! {
        result = Agent::run(config, executor, spool) => result,
        reason = died => Err(reason),
        result = tokio::signal::ctrl_c() => Ok(result?),
    }
}

fn text(name: &str, default: &str) -> String {
    std::env::var(name).unwrap_or_else(|_| default.into())
}

fn number(name: &str, default: u64) -> anyhow::Result<u64> {
    std::env::var(name).map_or(Ok(default), |text| text.parse().with_context(|| name.to_owned()))
}
