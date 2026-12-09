use std::process::ExitCode;

fn main() -> ExitCode {
    match narada::run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("narada: {error:#}");
            ExitCode::FAILURE
        }
    }
}
