use anyhow::{Context, bail};
use clap::{Args, Parser, Subcommand};
use rdf_fusion_fuzz::case::{Case, Target};
use rdf_fusion_fuzz::extension::Extensions;
use rdf_fusion_fuzz::known::{KNOWN_ISSUES, find_known_issue};
use rdf_fusion_fuzz::minimize::MinimizeOptions;
use rdf_fusion_fuzz::runner::{Finding, Runner};
use rdf_fusion_fuzz::supervisor::{RunOptions, run, run_worker};
use rdf_fusion_fuzz::targets::cli::BINARY;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

/// Fuzzes RDF Fusion
#[derive(Parser)]
struct Arguments {
    #[command(subcommand)]
    command: Command,
}

#[derive(Args, Clone)]
struct TargetArguments {
    /// The targets to run. Defaults to all targets. The `cli` target requires `--bin`.
    #[arg(short, long, value_enum, value_delimiter = ',')]
    target: Vec<Target>,
    /// The `rdf-fusion` binary for the `cli` target
    #[arg(long, env = "RDF_FUSION_FUZZ_BIN")]
    bin: Option<PathBuf>,
}

impl TargetArguments {
    fn targets(&self) -> anyhow::Result<Vec<Target>> {
        let targets = if self.target.is_empty() {
            let mut targets = Target::IN_PROCESS.to_vec();
            targets.extend(self.bin.is_some().then_some(Target::Cli));
            targets
        } else {
            self.target.clone()
        };
        if let Some(bin) = &self.bin {
            let bin = std::path::absolute(bin)?;
            if !bin.is_file() {
                bail!("{} does not exist", bin.display());
            }
            BINARY.get_or_init(|| bin);
        } else if targets.contains(&Target::Cli) {
            bail!("The `cli` target requires the path of the binary (--bin)");
        }
        Ok(targets)
    }
}

#[derive(Subcommand)]
enum Command {
    /// Generates and runs cases
    Run {
        #[command(flatten)]
        targets: TargetArguments,
        /// The seed of the run. Defaults to a random seed.
        #[arg(short, long)]
        seed: Option<u64>,
        /// Stop after this number of seconds
        #[arg(long)]
        seconds: Option<u64>,
        /// Stop after this number of cases
        #[arg(long)]
        cases: Option<u64>,
        /// The number of worker processes. Defaults to the number of CPUs.
        #[arg(short, long)]
        jobs: Option<usize>,
        /// Report a case as a hang after this number of seconds
        #[arg(long, default_value_t = 60)]
        hang_timeout: u64,
        /// The directory for the findings
        #[arg(long, default_value = "target/fuzz-findings")]
        output: PathBuf,
        /// Also report every case of these known issues, to check whether they hide other bugs
        #[arg(long, value_delimiter = ',')]
        report_known: Vec<String>,
    },
    /// Runs and minimizes the case with a seed that was reported by `run`
    Seed {
        #[arg(value_enum)]
        target: Target,
        seed: u64,
        /// Do not minimize the case
        #[arg(long)]
        no_minimize: bool,
        /// The `rdf-fusion` binary for the `cli` target
        #[arg(long, env = "RDF_FUSION_FUZZ_BIN")]
        bin: Option<PathBuf>,
    },
    /// Runs the case in a JSON file that was written by `run`
    Check {
        file: PathBuf,
        /// The `rdf-fusion` binary for the `cli` target
        #[arg(long, env = "RDF_FUSION_FUZZ_BIN")]
        bin: Option<PathBuf>,
    },
    /// Lists the known issues
    Known,
    /// Runs cases until the process is killed
    #[command(hide = true)]
    Worker {
        #[command(flatten)]
        targets: TargetArguments,
        #[arg(long)]
        seed: u64,
        #[arg(long)]
        offset: u64,
    },
}

fn main() -> ExitCode {
    // Uses the stack size of the threads of Tokio, on which applications run queries.
    let result = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| execute(Arguments::parse().command))
        .expect("Can start a thread")
        .join()
        .expect("The fuzzer does not panic");
    match result {
        Ok(code) => code,
        Err(error) => {
            eprintln!("Error: {error:?}");
            ExitCode::from(2)
        }
    }
}

fn execute(command: Command) -> anyhow::Result<ExitCode> {
    match command {
        Command::Run {
            targets,
            seed,
            seconds,
            cases,
            jobs,
            hang_timeout,
            output,
            report_known,
        } => {
            let seed = seed.unwrap_or_else(random_seed);
            let list = targets.targets()?;
            let mut worker_arguments =
                vec!["worker".to_owned(), "--seed".to_owned(), seed.to_string()];
            for target in &list {
                let name = format!("{target:?}").to_ascii_lowercase();
                worker_arguments.extend(["--target".to_owned(), name]);
            }
            if let Some(bin) = BINARY.get() {
                let bin = bin.to_str().context("The path must be valid UTF-8")?;
                worker_arguments.extend(["--bin".to_owned(), bin.to_owned()]);
            }
            let options = RunOptions {
                targets: list,
                seed,
                max_cases: cases,
                max_duration: seconds.map(Duration::from_secs),
                jobs: jobs.unwrap_or_else(|| {
                    std::thread::available_parallelism().map_or(1, Into::into)
                }),
                hang_timeout: Duration::from_secs(hang_timeout),
                worker_arguments,
                output,
                report_known,
            };
            println!("Seed of the run: {seed}, targets: {:?}", options.targets);
            let summary = run(&options, |finding, is_new| {
                if is_new {
                    println!("{}\n{finding}", "=".repeat(80));
                }
            })?;

            println!("{}", "=".repeat(80));
            println!("Ran {} cases.", summary.cases);
            for (issue, count) in &summary.known_issues {
                println!("{count:>6}x known issue: {issue}");
            }
            for (fingerprint, (finding, count)) in &summary.findings {
                let fingerprint = fingerprint.chars().take(120).collect::<String>();
                println!("{count:>6}x seed {}: {fingerprint}", finding.seed);
            }
            Ok(if summary.findings.is_empty() {
                ExitCode::SUCCESS
            } else {
                ExitCode::FAILURE
            })
        }
        Command::Seed {
            target,
            seed,
            no_minimize,
            bin,
        } => {
            set_binary(target, bin)?;
            let runner = Runner::new(Extensions::default())?;
            if no_minimize {
                return check(&runner, &runner.generate(target, seed));
            }
            println!("{}\n", runner.generate(target, seed));
            let finding = runner.fuzz(target, seed, MinimizeOptions::default(), |_| {});
            Ok(match finding {
                Some(finding) => {
                    println!("{}\n{finding}", "=".repeat(80));
                    ExitCode::FAILURE
                }
                None => {
                    println!("The case did not fail.");
                    ExitCode::SUCCESS
                }
            })
        }
        Command::Check { file, bin } => {
            let bytes = std::fs::File::open(&file)
                .with_context(|| format!("Could not open {}", file.display()))?;
            let value: serde_json::Value = serde_json::from_reader(bytes)?;
            // The file either contains a finding or only a case.
            let case: Case = match serde_json::from_value::<Finding>(value.clone()) {
                Ok(finding) => finding.case,
                Err(_) => serde_json::from_value(value)?,
            };
            set_binary(case.target(), bin)?;
            check(&Runner::new(Extensions::default())?, &case)
        }
        Command::Known => {
            for issue in KNOWN_ISSUES {
                println!("{} ({:?}): {}", issue.id, issue.owner, issue.description);
            }
            Ok(ExitCode::SUCCESS)
        }
        Command::Worker {
            targets,
            seed,
            offset,
        } => {
            let runner = Runner::new(Extensions::default())?;
            run_worker(&runner, &targets.targets()?, seed, offset, 1)?;
            Ok(ExitCode::SUCCESS)
        }
    }
}

fn set_binary(target: Target, bin: Option<PathBuf>) -> anyhow::Result<()> {
    let arguments = TargetArguments {
        target: vec![target],
        bin,
    };
    arguments.targets().map(drop)
}

fn check(runner: &Runner, case: &Case) -> anyhow::Result<ExitCode> {
    println!("{case}");
    Ok(match runner.run(case) {
        Some(failure) => {
            println!("{failure}");
            if let Some(issue) = find_known_issue(case, &failure) {
                println!("Known issue: {}", issue.id);
            }
            ExitCode::FAILURE
        }
        None => {
            println!("The case did not fail.");
            ExitCode::SUCCESS
        }
    })
}

fn random_seed() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |duration| duration.as_nanos() as u64)
}
