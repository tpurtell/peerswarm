use clap::Parser;
use peerswarm::cli::Cli;

fn main() {
    let cli = Cli::parse();
    match peerswarm::run(cli) {
        Ok(code) => std::process::exit(code),
        Err(err) => {
            eprintln!("peerswarm: error: {err:#}");
            std::process::exit(1);
        }
    }
}
