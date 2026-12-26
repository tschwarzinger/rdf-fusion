//! Fuzzes the `rdf-fusion` binary, including its HTTP server.
//!
//! Every command starts a new process, so this target is much slower than the other ones. It covers
//! what they cannot: the arguments, the environment, files on disk, and real connections.

use crate::case::{Minimize, Part, parse_quads, quad_lines, write_section};
use crate::extension::Extensions;
use crate::failure::{Failure, FailureKind};
use crate::generate::data::{Vocabulary, parse_quad};
use crate::generate::text::QueryTraits;
use crate::oracle::{
    EvaluationError, Oxigraph, is_reference_exact, results_stored_by_oxigraph,
};
use crate::results::{Comparison, Results, Solutions};
use crate::rng::Rng;
use crate::targets::{generate_query, internal_error};
use anyhow::{Context, bail, ensure};
use datafusion::common::instant::Instant;
use oxigraph::model::{NamedNode, Quad};
use oxigraph::sparql::results::{
    QueryResultsFormat, QueryResultsParser, SliceQueryResultsParserOutput,
};
use oxrdfio::{RdfFormat, RdfParser};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};
use std::fmt::{Display, Formatter};
use std::net::TcpListener;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};

/// The path of the `rdf-fusion` binary.
pub static BINARY: OnceLock<PathBuf> = OnceLock::new();

const COMMAND_TIMEOUT: Duration = Duration::from_secs(60);

/// Commands that are executed on the same storage.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CliCase {
    /// `delta-quads` or `parquet`.
    pub storage: String,
    pub encoding: String,
    /// The input files in N-Quads. A `parquet` storage can only be loaded once, so it loads all
    /// files with a single command.
    pub files: Vec<Vec<String>>,
    pub optimize: bool,
    /// Queries for the `query` command.
    pub queries: Vec<String>,
    /// Queries for the server.
    pub requests: Vec<String>,
    /// Values for the environment variables.
    pub environment: Vec<(String, String)>,
}

impl CliCase {
    /// Generates a case.
    pub fn generate(rng: &mut Rng, extensions: &Extensions) -> Self {
        let vocabulary = Vocabulary::new(extensions);
        let storage = *rng.pick(&["delta-quads", "parquet"]);
        let mut files = Vec::new();
        for _ in 0..rng.between(1, 3) {
            files.push(quad_lines(&vocabulary.dataset(rng)));
        }
        if files.iter().all(Vec::is_empty) {
            files.push(vec![format!("{} .", vocabulary.quad(rng))]);
        }
        let encodings = if storage == "parquet" {
            &["string", "plain-term"][..]
        } else {
            &["string", "plain-term", "object-id"][..]
        };
        let mut environment = Vec::new();
        for (name, values) in [
            (
                "RDF_FUSION_EXECUTION_OPTIMIZATION_LEVEL",
                &["none", "full"][..],
            ),
            ("DATAFUSION_EXECUTION_TARGET_PARTITIONS", &["1", "3"][..]),
            ("DATAFUSION_EXECUTION_BATCH_SIZE", &["1", "10"][..]),
            ("RDF_FUSION_EXECUTION_SMALL_SCAN_THRESHOLD", &["1M"][..]),
            (
                "RDF_FUSION_STORAGE_PARQUET_SORT_ORDERS",
                &["NATIVE(GPOS)", "GSPO"][..],
            ),
        ] {
            if rng.chance(40) {
                environment.push((name.to_owned(), (*rng.pick(values)).to_owned()));
            }
        }
        Self {
            storage: storage.to_owned(),
            encoding: (*rng.pick(encodings)).to_owned(),
            files,
            optimize: rng.chance(30),
            queries: vec![generate_query(rng, extensions)],
            requests: (0..rng.below(8))
                .map(|_| generate_query(rng, extensions))
                .collect(),
            environment,
        }
    }

    /// Runs the case.
    pub async fn run(&self, extensions: &Extensions) -> Result<(), Failure> {
        let directory =
            tempfile::tempdir().map_err(|e| internal_error("temporary directory", e))?;
        self.write_files(directory.path())
            .map_err(|e| internal_error("temporary directory", e))?;
        let runner = Runner {
            case: self,
            directory: directory.path(),
        };

        let quads = self.quads();
        let data = quad_lines(&quads);
        let oxigraph = Oxigraph::new(&quads, extensions)
            .map_err(|e| internal_error("oxigraph", e))?;

        let files = (0..self.files.len())
            .map(|i| format!("input{i}.nq"))
            .collect::<Vec<_>>();
        if self.storage == "parquet" {
            let mut arguments = vec!["load"];
            arguments.extend(files.iter().map(String::as_str));
            runner.run_successfully("load", &arguments).await?;
        } else {
            for file in &files {
                runner.run_successfully("load", &["load", file]).await?;
            }
            if self.optimize {
                runner.run_successfully("optimize", &["optimize"]).await?;
            }
        }

        runner
            .run_successfully("dump", &["dump", "output.nq"])
            .await?;
        runner.check_dump(&quads)?;

        for query in &self.queries {
            let (success, output, error) = runner.run(&["query", query]).await?;
            let actual = if success {
                parse_results(&output, QueryResultsFormat::Tsv)
                    .map_err(|e| internal_error("query output", format!("{e:#}")))
                    .map(Ok)?
            } else {
                Err(error)
            };
            check_results("query", &data, &oxigraph, query, actual)?;
        }

        if !self.requests.is_empty() {
            self.run_server(&runner, &data, &oxigraph).await?;
        }
        Ok(())
    }

    /// Returns the union of all files.
    fn quads(&self) -> Vec<Quad> {
        // Blank nodes of different files are different.
        let mut result = Vec::new();
        for (i, file) in self.files.iter().enumerate() {
            let lines = file
                .iter()
                .map(|line| line.replace(" _:", &format!(" _:f{i}")))
                .map(|line| match line.strip_prefix("_:") {
                    Some(rest) => format!("_:f{i}{rest}"),
                    None => line,
                })
                .collect::<Vec<_>>();
            for quad in parse_quads(&lines) {
                if !result.contains(&quad) {
                    result.push(quad);
                }
            }
        }
        result
    }

    fn write_files(&self, directory: &Path) -> std::io::Result<()> {
        for (i, file) in self.files.iter().enumerate() {
            let content = file.iter().map(|line| format!("{line}\n"));
            std::fs::write(
                directory.join(format!("input{i}.nq")),
                content.collect::<String>(),
            )?;
        }
        Ok(())
    }

    async fn run_server(
        &self,
        runner: &Runner<'_>,
        data: &[String],
        oxigraph: &Oxigraph,
    ) -> Result<(), Failure> {
        let (mut server, port) = runner
            .start_server()
            .await
            .map_err(|e| internal_error("serve", format!("{e:#}")))?;
        for (i, query) in self.requests.iter().enumerate() {
            let format = [QueryResultsFormat::Json, QueryResultsFormat::Xml]
                [(i + query.len()) % 2];
            let response = send_query(port, query, format.media_type())
                .await
                .map_err(|e| internal_error("connection", format!("{e:#}")))?;
            let actual = if response.status == 200 {
                let is_graph = response.content_type.starts_with("application/n-triples");
                let results = if is_graph {
                    parse_graph(&response.body)
                } else {
                    parse_results(&response.body, format)
                };
                Ok(results.map_err(|e| {
                    let body = String::from_utf8_lossy(&response.body);
                    internal_error("response", format!("{e:#}\n{body}"))
                })?)
            } else {
                Err(format!(
                    "{}: {}",
                    response.status,
                    String::from_utf8_lossy(&response.body)
                ))
            };
            // The server resolves relative IRIs against a fixed base IRI.
            let query = format!("BASE <http://localhost:7878> {query}");
            check_results("server", data, oxigraph, &query, actual)?;
        }
        if let Ok(Some(status)) = server.try_wait() {
            return Err(internal_error("serve", format!("exited early: {status}")));
        }
        server
            .kill()
            .await
            .map_err(|e| internal_error("serve", e))?;
        Ok(())
    }
}

/// Compares the results with the ones of Oxigraph.
fn check_results(
    check: &str,
    data: &[String],
    oxigraph: &Oxigraph,
    query: &str,
    actual: Result<Results, String>,
) -> Result<(), Failure> {
    let expected = oxigraph.query(query);
    let actual = match (&expected, actual) {
        (_, Err(error)) if error.contains("mplemented") => return Ok(()),
        (Err(EvaluationError::Syntax(_)), Err(_)) => return Ok(()),
        (Err(EvaluationError::Syntax(error)), Ok(_)) => {
            return Err(Failure::new(
                FailureKind::Acceptance,
                "invalid",
                format!("accepted an invalid query: {error}"),
            ));
        }
        // The query was rejected, i.e., the evaluation did not start.
        (Ok(_), Err(error))
            if error.contains("error at ") || error.contains("Planning error") =>
        {
            return Err(Failure::new(
                FailureKind::Acceptance,
                "valid",
                format!("rejected a valid query: {error}"),
            ));
        }
        (_, Err(error)) => return Err(internal_error(check, error)),
        (_, Ok(actual)) => actual,
    };
    let traits = QueryTraits::new(query);
    if traits.nondeterministic
        || traits.slice.is_some()
        || !is_reference_exact(data, query)
    {
        return Ok(());
    }
    let Ok(expected) = expected else {
        return Ok(());
    };
    // All commands print the triples of a graph as solutions.
    let expected = match (expected, &actual) {
        (Results::Graph(graph), Results::Solutions(_)) => Results::Graph(graph),
        (expected, _) => expected,
    };
    let actual = match (&expected, actual) {
        (Results::Graph(_), Results::Solutions(solutions)) => Results::Graph(Solutions {
            variables: vec!["s".to_owned(), "p".to_owned(), "o".to_owned()],
            rows: solutions.rows,
        }),
        (_, actual) => actual,
    };
    let comparison = Comparison {
        blank_nodes: HashSet::new(),
        group_concat: traits.group_concat,
    };
    match comparison.difference(
        &results_stored_by_oxigraph(&expected),
        &results_stored_by_oxigraph(&actual),
    ) {
        Some(message) => Err(Failure::new(
            FailureKind::WrongResult,
            check,
            format!("{message}\n{query}"),
        )),
        None => Ok(()),
    }
}

/// Runs the commands of a case.
struct Runner<'a> {
    case: &'a CliCase,
    directory: &'a Path,
}

impl Runner<'_> {
    fn command(&self, arguments: &[&str]) -> Command {
        let binary = BINARY
            .get()
            .expect("The path of the binary must be set for this target");
        // A location with a trailing slash is the directory of a dataset.
        let mut command = Command::new(binary);
        command
            .current_dir(self.directory)
            .env("RDF_FUSION_LOCAL_WORK_DIR", self.directory.join("work"))
            .envs(self.case.environment.iter().cloned())
            .args(["--storage-type", &self.case.storage])
            .args(["--encoding", &self.case.encoding])
            .args(["--location", "./storage/"])
            .args(arguments)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        command
    }

    /// Runs a command and returns whether it was successful, its output, and its errors.
    async fn run(&self, arguments: &[&str]) -> Result<(bool, Vec<u8>, String), Failure> {
        let output =
            tokio::time::timeout(COMMAND_TIMEOUT, self.command(arguments).output())
                .await
                .map_err(|_| {
                    Failure::new(FailureKind::Hang, "command", format!("{arguments:?}"))
                })?
                .map_err(|e| internal_error("start command", e))?;
        let error = String::from_utf8_lossy(&output.stderr).into_owned();
        if let Some((_, message)) = error.split_once("panicked at") {
            return Err(Failure::new(
                FailureKind::Panic,
                "command",
                format!("{}\n{arguments:?}", message.replacen('\n', " ", 1)),
            ));
        }
        if output.status.code().is_none() {
            return Err(Failure::new(
                FailureKind::Crash,
                "command",
                format!("{}: {arguments:?}\n{error}", output.status),
            ));
        }
        // The remaining lines are logs.
        let error = match error.find("Error: ") {
            Some(start) => error[start..].to_owned(),
            None => error,
        };
        Ok((output.status.success(), output.stdout, error))
    }

    async fn run_successfully(
        &self,
        check: &str,
        arguments: &[&str],
    ) -> Result<(), Failure> {
        match self.run(arguments).await? {
            (true, _, _) => Ok(()),
            (false, _, error) => Err(internal_error(check, error)),
        }
    }

    fn check_dump(&self, expected: &[Quad]) -> Result<(), Failure> {
        let bytes = std::fs::File::open(self.directory.join("output.nq"))
            .map_err(|e| internal_error("dump", e))?;
        let actual = RdfParser::from_format(RdfFormat::NQuads)
            .for_reader(bytes)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| internal_error("dump", e))?;
        let normalize = |quads: &[Quad]| {
            let mut lines = quads
                .iter()
                .map(|quad| {
                    let quad = quad.to_string();
                    let tokens = quad.split(' ').map(|token| {
                        if token.starts_with("_:") {
                            "_:b"
                        } else {
                            token
                        }
                    });
                    tokens.collect::<Vec<_>>().join(" ")
                })
                .collect::<Vec<_>>();
            lines.sort();
            lines
        };
        let (expected, actual) = (normalize(expected), normalize(&actual));
        if expected == actual {
            return Ok(());
        }
        let expected = expected.into_iter().collect::<BTreeSet<_>>();
        let actual = actual.into_iter().collect::<BTreeSet<_>>();
        Err(Failure::new(
            FailureKind::WrongResult,
            "dump",
            format!(
                "missing: {:?}\nunexpected: {:?}",
                expected.difference(&actual).collect::<Vec<_>>(),
                actual.difference(&expected).collect::<Vec<_>>()
            ),
        ))
    }

    async fn start_server(&self) -> anyhow::Result<(Child, u16)> {
        // Another process could use the port in the meantime, but this is unlikely.
        let port = TcpListener::bind("127.0.0.1:0")?.local_addr()?.port();
        let address = format!("127.0.0.1:{port}");
        let mut server = self
            .command(&["serve", "--bind", &address])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()?;
        let start = Instant::now();
        while TcpStream::connect(&address).await.is_err() {
            if let Some(status) = server.try_wait()? {
                bail!("the server exited: {status}");
            }
            ensure!(
                start.elapsed() < COMMAND_TIMEOUT,
                "the server did not start"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        Ok((server, port))
    }
}

struct Response {
    status: u16,
    content_type: String,
    body: Vec<u8>,
}

/// Sends a query to the server. This does not justify the dependency on an HTTP client.
async fn send_query(port: u16, query: &str, accept: &str) -> anyhow::Result<Response> {
    let mut stream = TcpStream::connect(("127.0.0.1", port)).await?;
    let head = format!(
        "POST /repositories/default/query HTTP/1.0\r\nHost: localhost\r\n\
         Content-Type: application/sparql-query\r\n\
         Accept: {accept}, application/n-triples;q=0.5\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        query.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(query.as_bytes()).await?;
    let mut response = Vec::new();
    tokio::time::timeout(COMMAND_TIMEOUT, stream.read_to_end(&mut response))
        .await
        .context("the server did not respond")??;

    let end = response
        .windows(4)
        .position(|window| window == b"\r\n\r\n")
        .context("the response has no head")?;
    let body = response.split_off(end + 4);
    let head = String::from_utf8(response)?.to_ascii_lowercase();
    let status = head.split(' ').nth(1).context("no status")?.parse()?;
    let content_type = head
        .lines()
        .find_map(|line| line.strip_prefix("content-type: "))
        .unwrap_or_default()
        .to_owned();
    Ok(Response {
        status,
        content_type,
        body,
    })
}

fn parse_results(bytes: &[u8], format: QueryResultsFormat) -> anyhow::Result<Results> {
    Ok(
        match QueryResultsParser::from_format(format).for_slice(bytes)? {
            SliceQueryResultsParserOutput::Boolean(value) => Results::Boolean(value),
            SliceQueryResultsParserOutput::Solutions(solutions) => {
                let variables = solutions
                    .variables()
                    .iter()
                    .map(|v| v.as_str().to_owned())
                    .collect();
                let mut rows = Vec::new();
                for solution in solutions {
                    rows.push(solution?.values().to_vec());
                }
                Results::Solutions(Solutions { variables, rows })
            }
        },
    )
}

fn parse_graph(bytes: &[u8]) -> anyhow::Result<Results> {
    let mut rows = Vec::new();
    for quad in RdfParser::from_format(RdfFormat::NTriples).for_slice(bytes) {
        let quad = quad?;
        let predicate: NamedNode = quad.predicate;
        rows.push(vec![
            Some(quad.subject.into()),
            Some(predicate.into()),
            Some(quad.object),
        ]);
    }
    Ok(Results::Graph(Solutions {
        variables: vec!["s".to_owned(), "p".to_owned(), "o".to_owned()],
        rows,
    }))
}

impl Minimize for CliCase {
    fn parts(&self) -> Vec<Part> {
        let mut result = vec![
            Part::Items(self.queries.clone()),
            Part::Items(self.requests.clone()),
            Part::Items(
                self.environment
                    .iter()
                    .map(|e| serde_json::to_string(e).expect("Can be serialized"))
                    .collect(),
            ),
        ];
        result.extend(self.files.iter().cloned().map(Part::Items));
        result.extend(self.queries.iter().cloned().map(Part::Sparql));
        result.extend(self.requests.iter().cloned().map(Part::Sparql));
        result
    }

    fn with_part(&self, index: usize, part: Part) -> Option<Self> {
        let mut result = self.clone();
        match (index, part) {
            (0, Part::Items(queries)) => result.queries = queries,
            (1, Part::Items(requests)) => result.requests = requests,
            (2, Part::Items(environment)) => {
                result.environment = environment
                    .iter()
                    .map(|e| serde_json::from_str(e).ok())
                    .collect::<Option<_>>()?;
            }
            (_, Part::Items(lines)) => {
                lines.iter().for_each(|line| drop(parse_quad(line)));
                *result.files.get_mut(index - 3)? = lines;
            }
            (_, Part::Sparql(text)) => {
                let index = index.checked_sub(3 + self.files.len())?;
                *result
                    .queries
                    .iter_mut()
                    .chain(&mut result.requests)
                    .nth(index)? = text;
            }
            _ => return None,
        }
        Some(result)
    }
}

impl Display for CliCase {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        writeln!(f, "Storage: {} ({})", self.storage, self.encoding)?;
        write_section(
            f,
            "Environment",
            self.environment
                .iter()
                .map(|(name, value)| format!("{name}={value}")),
        )?;
        for file in &self.files {
            write_section(f, "File", file)?;
        }
        writeln!(f, "Optimize: {}", self.optimize)?;
        write_section(f, "Queries", &self.queries)?;
        write_section(f, "Requests", &self.requests)
    }
}
