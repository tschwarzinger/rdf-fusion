//! Runs cases in worker processes.
//!
//! A stack overflow aborts the entire process, and a hanging case cannot be stopped from within.
//! Hence, the cases run in separate processes that are observed and restarted.

use crate::case::{Case, Target};
use crate::failure::{Failure, FailureKind};
use crate::known::find_known_issue;
use crate::minimize::{MinimizeOptions, minimize};
use crate::rng::case_seed;
use crate::runner::{Finding, Runner};
use anyhow::Context;
use datafusion::common::instant::Instant;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc::{self, RecvTimeoutError};
use std::sync::{Mutex, PoisonError};
use std::time::Duration;

/// The options of a run.
#[derive(Debug, Clone)]
pub struct RunOptions {
    pub targets: Vec<Target>,
    pub seed: u64,
    pub max_cases: Option<u64>,
    pub max_duration: Option<Duration>,
    pub jobs: usize,
    pub hang_timeout: Duration,
    /// Arguments that start a worker with the current binary.
    pub worker_arguments: Vec<String>,
    /// The directory for the findings.
    pub output: PathBuf,
    /// The known issues whose cases are reported. This allows to check whether an issue hides bugs.
    pub report_known: Vec<String>,
}

/// The results of a run.
#[derive(Debug, Default)]
pub struct Summary {
    pub cases: u64,
    /// The first finding with each fingerprint, and how often it occurred.
    pub findings: BTreeMap<String, (Finding, usize)>,
    pub known_issues: BTreeMap<String, usize>,
}

/// A message of a worker.
#[derive(Serialize, Deserialize)]
#[allow(clippy::large_enum_variant, reason = "Messages are short-lived")]
enum Message {
    Started {
        target: Target,
        seed: u64,
    },
    /// The worker found a failure and starts to minimize it.
    Found(Finding),
    Minimizing,
    Finished(Option<Finding>),
}

/// Runs the cases `offset`, `offset + step`, ... until the process is killed.
pub fn run_worker(
    runner: &Runner,
    targets: &[Target],
    seed: u64,
    offset: u64,
    step: u64,
) -> anyhow::Result<()> {
    let send = |message: &Message| -> anyhow::Result<()> {
        let mut output = std::io::stdout().lock();
        serde_json::to_writer(&mut output, message)?;
        writeln!(output)?;
        Ok(output.flush()?)
    };
    let mut index = offset;
    loop {
        let (target, seed) = nth_case(targets, seed, index);
        send(&Message::Started { target, seed })?;
        let finding = runner.fuzz(target, seed, MinimizeOptions::default(), |finding| {
            let message = finding.map_or(Message::Minimizing, |finding| {
                Message::Found(finding.clone())
            });
            // The supervisor closed the pipe, which also fails for the next message.
            let _ = send(&message);
        });
        send(&Message::Finished(finding))?;
        index += step;
    }
}

fn nth_case(targets: &[Target], seed: u64, index: u64) -> (Target, u64) {
    let target = targets[(index % targets.len() as u64) as usize];
    (target, case_seed(seed, index))
}

/// Runs cases until the limits are reached.
pub fn run(
    options: &RunOptions,
    on_finding: impl Fn(&Finding, bool) + Sync,
) -> anyhow::Result<Summary> {
    std::fs::create_dir_all(&options.output)?;
    let summary = Mutex::new(Summary::default());
    let next = AtomicU64::new(0);
    let deadline = options
        .max_duration
        .map(|duration| Instant::now() + duration);

    let report = |finding: Finding| {
        let mut summary = summary.lock().unwrap_or_else(PoisonError::into_inner);
        let is_reviewed = finding
            .known_issue
            .as_ref()
            .is_some_and(|issue| options.report_known.contains(issue));
        if let Some(issue) = &finding.known_issue
            && !is_reviewed
        {
            *summary.known_issues.entry(issue.clone()).or_default() += 1;
            return;
        }
        let entry = summary
            .findings
            .entry(if is_reviewed {
                finding.seed.to_string()
            } else {
                finding.fingerprint()
            })
            .or_insert_with(|| (finding.clone(), 0));
        entry.1 += 1;
        let is_new = entry.1 == 1;
        drop(summary);
        if is_new {
            let name = format!("{:?}-{}.json", finding.target, finding.seed);
            let written = serde_json::to_vec_pretty(&finding)
                .map_err(std::io::Error::from)
                .and_then(|json| std::fs::write(options.output.join(name), json));
            if let Err(error) = written {
                eprintln!("Could not write the finding: {error}");
            }
        }
        on_finding(&finding, is_new);
    };

    std::thread::scope(|scope| {
        let handles = (0..options.jobs)
            .map(|_| {
                scope.spawn(|| {
                    // Every worker process is responsible for a range of indexes, such that a
                    // restarted worker does not repeat cases.
                    loop {
                        let is_done = deadline.is_some_and(|d| Instant::now() >= d)
                            || options
                                .max_cases
                                .is_some_and(|max| next.load(Ordering::Relaxed) >= max);
                        if is_done {
                            return anyhow::Ok(());
                        }
                        supervise_worker(options, &next, deadline, &summary, &report)?;
                    }
                })
            })
            .collect::<Vec<_>>();
        for handle in handles {
            handle.join().expect("The supervisor does not panic")?;
        }
        anyhow::Ok(())
    })?;
    Ok(summary.into_inner().unwrap_or_else(PoisonError::into_inner))
}

/// The number of cases after which a worker is replaced, such that leaks do not accumulate.
const CASES_PER_WORKER: u64 = 500;

/// Runs a single worker until it fails, or until its cases are finished.
fn supervise_worker(
    options: &RunOptions,
    next: &AtomicU64,
    deadline: Option<Instant>,
    summary: &Mutex<Summary>,
    report: &(impl Fn(Finding) + Sync),
) -> anyhow::Result<()> {
    let first = next.fetch_add(CASES_PER_WORKER, Ordering::Relaxed);
    let last = options
        .max_cases
        .map_or(u64::MAX, |max| max)
        .min(first + CASES_PER_WORKER);

    let mut start = first;
    while start < last {
        let mut worker = Command::new(std::env::current_exe()?)
            .args(&options.worker_arguments)
            .args(["--offset", &start.to_string()])
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .context("Could not start a worker")?;
        let messages = read_messages(&mut worker);

        let mut current = None;
        let mut found: Option<Finding> = None;
        let failure = loop {
            if start >= last || deadline.is_some_and(|d| Instant::now() >= d) {
                stop(&mut worker);
                // Do not lose a finding that is not minimized yet.
                if start < last
                    && let Some(finding) = found
                {
                    report(classify(finding));
                }
                return Ok(());
            }
            match messages.recv_timeout(options.hang_timeout) {
                Ok(Message::Started { target, seed }) => current = Some((target, seed)),
                Ok(Message::Found(finding)) => found = Some(finding),
                Ok(Message::Minimizing) => {}
                Ok(Message::Finished(finding)) => {
                    start += 1;
                    found = None;
                    summary.lock().unwrap_or_else(PoisonError::into_inner).cases += 1;
                    if let Some(finding) = finding {
                        report(finding);
                    }
                }
                Err(RecvTimeoutError::Timeout) => {
                    stop(&mut worker);
                    break Failure::new(FailureKind::Hang, "hang", "timeout");
                }
                Err(RecvTimeoutError::Disconnected) => {
                    let status = worker.wait()?;
                    break Failure::new(FailureKind::Crash, "crash", status.to_string());
                }
            }
        };

        start += 1;
        if let Some(finding) = found {
            // The minimization failed, but the original failure is still valid.
            report(classify(finding));
        } else if let Some((target, seed)) = current {
            report(minimize_in_processes(options, target, seed, failure)?);
        }
    }
    Ok(())
}

fn classify(mut finding: Finding) -> Finding {
    finding.known_issue = find_known_issue(&finding.case, &finding.failure)
        .map(|issue| issue.id.to_owned());
    finding
}

fn stop(worker: &mut Child) {
    // This only fails if the worker has already exited.
    let _ = worker.kill();
    let _ = worker.wait();
}

fn read_messages(worker: &mut Child) -> mpsc::Receiver<Message> {
    let (sender, receiver) = mpsc::channel();
    let output = worker.stdout.take().expect("The output is piped");
    std::thread::spawn(move || {
        for line in BufReader::new(output).lines().map_while(Result::ok) {
            let Ok(message) = serde_json::from_str(&line) else {
                continue;
            };
            if sender.send(message).is_err() {
                return;
            }
        }
    });
    receiver
}

/// Minimizes a crash or a hang by running every candidate in a separate process.
fn minimize_in_processes(
    options: &RunOptions,
    target: Target,
    seed: u64,
    failure: Failure,
) -> anyhow::Result<Finding> {
    let case = Case::generate(target, seed, &Default::default());
    let path = options.output.join(format!("candidate-{seed}.json"));
    // Hangs are much slower to minimize.
    let timeout = options.hang_timeout.min(Duration::from_secs(5));
    let minimize_options = MinimizeOptions {
        max_attempts: 300,
        max_duration: Duration::from_secs(120),
    };
    let case = minimize(&case, minimize_options, |case| {
        run_in_process(case, &path, timeout).is_ok_and(|kind| kind == Some(failure.kind))
    });
    let _ = std::fs::remove_file(&path);
    Ok(classify(Finding {
        target,
        seed,
        failure,
        case,
        known_issue: None,
    }))
}

/// Returns whether the case crashes or hangs.
fn run_in_process(
    case: &Case,
    path: &PathBuf,
    timeout: Duration,
) -> anyhow::Result<Option<FailureKind>> {
    std::fs::write(path, serde_json::to_vec(case)?)?;
    let mut process = Command::new(std::env::current_exe()?)
        .arg("check")
        .arg(path)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?;
    let start = Instant::now();
    loop {
        if let Some(status) = process.try_wait()? {
            // The process was terminated by a signal.
            return Ok(status.code().is_none().then_some(FailureKind::Crash));
        }
        if start.elapsed() > timeout {
            stop(&mut process);
            return Ok(Some(FailureKind::Hang));
        }
        std::thread::park_timeout(Duration::from_millis(5));
    }
}
