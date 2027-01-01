use std::process::ExitCode;

pub fn main() -> std::process::ExitCode {
    exit(ahadb_service::daemon::entry(
        std::env::args_os().skip(1).collect(),
    ))
}

fn exit(result: Result<(), ahadb_service::Failure>) -> ExitCode {
    if let Err(error) = result {
        eprintln!("ahadb-server: {}", error.code);
        ExitCode::FAILURE
    } else {
        ExitCode::SUCCESS
    }
}

#[cfg(test)]
#[path = "main_tests.rs"]
mod tests;
