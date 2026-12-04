use clap::Parser;
use peerswarm::cli::Cli;

fn main() {
    if peerswarm::ocr::maybe_run_ocr_git_wrapper_from_env() {
        return;
    }
    let cli = Cli::parse();
    let code = match peerswarm::run(cli) {
        Ok(code) => code,
        Err(err) => {
            eprintln!("peerswarm: error: {err:#}");
            1
        }
    };
    // `exit` stops threads that are still sending alerts, so give them a short, limited time first.
    peerswarm::push::wait_before_exit(peerswarm::push::EXIT_WAIT);
    std::process::exit(code)
}
