use std::{
    path::{Path, PathBuf},
    sync::LazyLock,
    time::Duration,
};

use pyo3::{
    IntoPyObjectExt, create_exception,
    exceptions::{PyFileExistsError, PyFileNotFoundError, PyRuntimeError, PyValueError},
    prelude::*,
    types::{PyDict, PyList},
};
use quark_client::{
    BlockReader, BlockWriter, BlockWriterConfig, ClientError, ClientIdentity, CoordinatorClient,
    WorkerPool, prelude::Schema,
};
use quark_core::proto::{INode, i_node::Info};
use quark_sql::{SqlError, SqlQueryResult, SqlSession, SqlStatementResult, normalize_remote_path};
use serde_json::Value;
use tokio::{io::AsyncWriteExt, runtime::Runtime, sync::Mutex};
use tonic::Code;

create_exception!(pyquark, QuarkError, PyRuntimeError);

fn error(err: SqlError) -> PyErr {
    match err {
        SqlError::Io(e) | SqlError::Client(ClientError::Io(e)) => e.into(),
        SqlError::Client(ClientError::Rpc(status)) => match status.code() {
            Code::NotFound => PyFileNotFoundError::new_err(status.message().to_owned()),
            Code::AlreadyExists => PyFileExistsError::new_err(status.message().to_owned()),
            Code::InvalidArgument => PyValueError::new_err(status.message().to_owned()),
            _ => QuarkError::new_err(status.to_string()),
        },
        SqlError::Client(ClientError::NotFound(message)) => PyFileNotFoundError::new_err(message),
        SqlError::Client(ClientError::InvalidArgument(_))
        | SqlError::Parse(_)
        | SqlError::UnknownTable(_)
        | SqlError::UnknownColumn(_)
        | SqlError::AmbiguousColumn(_)
        | SqlError::Unsupported(_)
        | SqlError::InvalidQuery(_)
        | SqlError::Plan(_) => PyValueError::new_err(err.to_string()),
        _ => QuarkError::new_err(err.to_string()),
    }
}

static RUNTIME: LazyLock<std::io::Result<Runtime>> = LazyLock::new(|| {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
});

// Poll the same future across timeouts so the main thread can handle Ctrl-C.
fn run<T: Send, E: Into<SqlError> + Send>(
    py: Python<'_>,
    future: impl Future<Output = Result<T, E>> + Send,
) -> PyResult<T> {
    let runtime = py
        .detach(|| RUNTIME.as_ref())
        .map_err(|e| QuarkError::new_err(format!("could not start Tokio runtime: {e}")))?;
    let mut future = std::pin::pin!(future);
    loop {
        let result = py.detach(|| {
            runtime.block_on(async {
                tokio::time::timeout(Duration::from_millis(100), &mut future).await
            })
        });
        py.check_signals()?;
        if let Ok(result) = result {
            return result.map_err(|e| error(e.into()));
        }
    }
}

fn expand(py: Python<'_>, path: PathBuf) -> PyResult<PathBuf> {
    py.import("os.path")?
        .call_method1("expanduser", (path,))?
        .extract()
}

async fn mkdir_all(client: &mut CoordinatorClient, path: &str) -> quark_client::Result<()> {
    let mut current = String::new();
    for part in path.split('/').filter(|s| !s.is_empty()) {
        current.push('/');
        current.push_str(part);
        match client.create_directory(&current).await {
            Ok(_) => (),
            Err(ClientError::Rpc(status)) if status.code() == Code::AlreadyExists => {
                if !client.stat(&current).await?.is_directory {
                    return Err(ClientError::Rpc(status));
                }
            }
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

fn entry(py: Python<'_>, path: String, node: INode) -> PyResult<Py<PyDict>> {
    let size = match node.info {
        Some(Info::FileInfo(info)) => info.size_bytes,
        _ => 0,
    };
    let dict = PyDict::new(py);
    dict.set_item("name", node.name)?;
    dict.set_item("path", path)?;
    dict.set_item("is_dir", node.is_directory)?;
    dict.set_item("size", size)?;
    Ok(dict.unbind())
}

type Columns = Vec<(String, String, bool)>;
fn columns(schema: Schema) -> Columns {
    schema
        .fields
        .into_iter()
        .map(|f| (f.name, format!("{:?}", f.data_type), f.nullable))
        .collect()
}

fn value(py: Python<'_>, v: Value) -> PyResult<Py<PyAny>> {
    match v {
        Value::Null => Ok(py.None()),
        Value::Bool(b) => b.into_py_any(py),
        Value::String(s) => s.into_py_any(py),
        Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                i.into_py_any(py)
            } else if let Some(u) = n.as_u64() {
                u.into_py_any(py)
            } else {
                n.as_f64().into_py_any(py)
            }
        }
        Value::Array(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(value(py, item)?)?;
            }
            Ok(list.into_any().unbind())
        }
        Value::Object(map) => Ok(row(py, map)?.into_any()),
    }
}

fn row(py: Python<'_>, map: serde_json::Map<String, Value>) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    for (key, v) in map {
        dict.set_item(key, value(py, v)?)?;
    }
    Ok(dict.unbind())
}

type Rows = Vec<Py<PyDict>>;
fn rows(py: Python<'_>, result: SqlQueryResult) -> PyResult<Rows> {
    result.rows.into_iter().map(|map| row(py, map)).collect()
}

fn statement_rows(py: Python<'_>, result: SqlStatementResult) -> PyResult<Rows> {
    match result {
        SqlStatementResult::Select(result) => rows(py, *result),
        SqlStatementResult::Explain(plan) => {
            let dict = PyDict::new(py);
            dict.set_item("plan", plan)?;
            Ok(vec![dict.unbind()])
        }
    }
}

#[pyclass(frozen, module = "pyquark")]
struct Connection {
    session: Mutex<SqlSession>,
    client: CoordinatorClient,
    workers: WorkerPool,
}

#[pyfunction]
#[pyo3(signature = (coordinator_addr="http://[::1]:50000", client_id=None))]
fn connect(py: Python<'_>, coordinator_addr: &str, client_id: Option<u64>) -> PyResult<Connection> {
    let session = run(py, async {
        match client_id {
            Some(id) => {
                SqlSession::connect_with_identity(coordinator_addr, ClientIdentity::new_client(id))
                    .await
            }
            None => SqlSession::connect(coordinator_addr).await,
        }
    })?;
    Ok(Connection {
        client: session.context().coordinator().clone(),
        session: Mutex::new(session),
        workers: WorkerPool::new(),
    })
}

#[pymethods]
impl Connection {
    #[pyo3(signature = (local_path, remote_path, block_size_mib=None, replication_factor=None))]
    fn upload(
        &self,
        py: Python<'_>,
        local_path: PathBuf,
        remote_path: &str,
        block_size_mib: Option<usize>,
        replication_factor: Option<u32>,
    ) -> PyResult<()> {
        let local = expand(py, local_path)?;
        let remote = normalize_remote_path(remote_path);
        let mut config = BlockWriterConfig {
            replication_factor,
            ..Default::default()
        };
        if let Some(mib) = block_size_mib {
            config.block_size = mib
                .checked_mul(1024 * 1024)
                .ok_or_else(|| PyValueError::new_err("block_size_mib too large"))?;
        }
        run(py, async {
            let mut client = self.client.clone();
            let mut writer = BlockWriter::from_coordinator_and_pool(
                client.clone(),
                config,
                self.workers.clone(),
            )?;
            if let Some((parent, _)) = remote.rsplit_once('/') {
                mkdir_all(&mut client, parent).await?;
            }
            writer.upload_file(local, remote).await.map(|_| ())
        })
    }

    fn download(&self, py: Python<'_>, local_path: PathBuf, remote_path: &str) -> PyResult<u64> {
        let local = expand(py, local_path)?;
        let remote = normalize_remote_path(remote_path);
        run(py, async {
            let mut reader =
                BlockReader::from_coordinator_and_pool(self.client.clone(), self.workers.clone());
            // Only replace the destination after the entire download succeeds.
            let temp = tempfile::NamedTempFile::new_in(
                local
                    .parent()
                    .filter(|p| !p.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new(".")),
            )?;
            let (file, path) = temp.into_parts();
            let mut file = tokio::fs::File::from_std(file);
            let bytes = reader.download_file(&remote, &mut file).await?;
            file.flush().await?;
            drop(file);
            path.persist(local).map_err(|e| e.error)?;
            Ok::<_, ClientError>(bytes)
        })
    }

    #[pyo3(signature = (remote_path="/"))]
    fn list(&self, py: Python<'_>, remote_path: &str) -> PyResult<Rows> {
        let path = normalize_remote_path(remote_path);
        let nodes = run(py, self.client.clone().list_directory(&path))?;
        nodes
            .into_iter()
            .map(|node| {
                entry(
                    py,
                    format!("{}/{}", path.trim_end_matches('/'), node.name),
                    node,
                )
            })
            .collect()
    }

    fn stat(&self, py: Python<'_>, remote_path: &str) -> PyResult<Py<PyDict>> {
        let path = normalize_remote_path(remote_path);
        let node = run(py, self.client.clone().stat(&path))?;
        entry(py, path, node)
    }

    #[pyo3(signature = (remote_path, parents=false))]
    fn mkdir(&self, py: Python<'_>, remote_path: &str, parents: bool) -> PyResult<()> {
        let path = normalize_remote_path(remote_path);
        let mut client = self.client.clone();
        if parents {
            run(py, mkdir_all(&mut client, &path))
        } else {
            run(py, client.create_directory(path)).map(|_| ())
        }
    }

    #[pyo3(signature = (remote_path, recursive=false))]
    fn rm(&self, py: Python<'_>, remote_path: &str, recursive: bool) -> PyResult<()> {
        run(
            py,
            self.client
                .clone()
                .delete(normalize_remote_path(remote_path), recursive),
        )
    }

    fn rename(&self, py: Python<'_>, src: &str, dst: &str) -> PyResult<()> {
        run(
            py,
            self.client
                .clone()
                .rename(normalize_remote_path(src), normalize_remote_path(dst)),
        )
    }

    fn register(&self, py: Python<'_>, table_name: &str, remote_path: &str) -> PyResult<Columns> {
        run(py, async {
            self.session
                .lock()
                .await
                .register(table_name, remote_path)
                .await
        })
        .map(columns)
    }

    fn tables(&self, py: Python<'_>) -> Vec<String> {
        py.detach(|| {
            let session = self.session.blocking_lock();
            let mut names: Vec<_> = session.catalog().table_names().map(str::to_owned).collect();
            names.sort();
            names
        })
    }

    fn schema(&self, py: Python<'_>, table_name: &str) -> PyResult<Columns> {
        py.detach(|| {
            self.session
                .blocking_lock()
                .catalog()
                .get(table_name)
                .map(|t| columns(t.schema()))
        })
        .ok_or_else(|| error(SqlError::UnknownTable(table_name.to_owned())))
    }

    /// Plan a SELECT without executing it or creating output files.
    fn explain(&self, py: Python<'_>, sql: &str) -> PyResult<String> {
        run(py, async { self.session.lock().await.explain(sql).await })
    }

    fn execute(&self, py: Python<'_>, sql: &str) -> PyResult<Rows> {
        let result = run(py, async { self.session.lock().await.execute(sql).await })?;
        statement_rows(py, result)
    }

    /// Return the rows and the coordinator profile from the same execution.
    fn execute_with_metrics(&self, py: Python<'_>, sql: &str) -> PyResult<(Rows, Py<PyDict>)> {
        let result = match run(py, async { self.session.lock().await.execute(sql).await })? {
            SqlStatementResult::Select(result) => *result,
            SqlStatementResult::Explain(_) => {
                return Err(error(SqlError::Unsupported(
                    "execute_with_metrics only supports SELECT queries; use explain() for EXPLAIN"
                        .into(),
                )));
            }
        };
        let profile = PyDict::new(py);
        profile.set_item("job_id", &result.job_id)?;
        profile.set_item("metrics", value(py, serde_json::json!(result.metrics))?)?;
        profile.set_item("tasks", value(py, serde_json::json!(result.tasks))?)?;
        Ok((rows(py, result)?, profile.unbind()))
    }

    fn execute_all(&self, py: Python<'_>, sql: &str) -> PyResult<Vec<Rows>> {
        let results = run(py, async {
            self.session.lock().await.execute_all(sql).await
        })?;
        results
            .into_iter()
            .map(|result| statement_rows(py, result))
            .collect()
    }
}

#[pymodule]
fn pyquark(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("QuarkError", m.py().get_type::<QuarkError>())?;
    m.add_class::<Connection>()?;
    m.add_function(wrap_pyfunction!(connect, m)?)?;
    Ok(())
}
