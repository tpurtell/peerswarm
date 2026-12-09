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
    // `exit` stops threads that are still sending alerts or mirroring asks to GitHub, so give them a short, limited time first.
    wait_for_background_before_exit(peerswarm::push::EXIT_WAIT);
    std::process::exit(code)
}

/// Wait concurrently for in-flight push alerts and `ask create` GitHub comments so both get the
/// full `limit` budget without a slow/hanging push starving `gh issue comment` (or doubling the
/// total CLI exit bound).
fn wait_for_background_before_exit(limit: std::time::Duration) {
    let push_pending = peerswarm::push::has_pending_before_exit();
    let gh_pending = peerswarm::operator::has_pending_before_exit();
    match (push_pending, gh_pending) {
        (false, false) => {}
        (true, false) => peerswarm::push::wait_before_exit(limit),
        (false, true) => peerswarm::operator::wait_before_exit(limit),
        (true, true) => {
            let start = std::time::Instant::now();
            let mut ran_gh_concurrently = false;
            std::thread::scope(|s| {
                let gh_handle = std::thread::Builder::new()
                    .spawn_scoped(s, || peerswarm::operator::wait_before_exit(limit));
                ran_gh_concurrently = gh_handle.is_ok();
                peerswarm::push::wait_before_exit(limit);
                if let Ok(h) = gh_handle {
                    let _ = h.join();
                }
            });
            if !ran_gh_concurrently {
                peerswarm::operator::wait_before_exit(limit.saturating_sub(start.elapsed()));
            }
        }
    }
}
