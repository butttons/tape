use std::process::ExitCode;

fn main() -> ExitCode {
    match tape_cli::commands::run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("tape: {err:#}");
            ExitCode::FAILURE
        }
    }
}
