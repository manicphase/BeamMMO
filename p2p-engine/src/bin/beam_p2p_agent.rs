use p2p_netcode::agent::config::{AgentConfig, HELP};
use p2p_netcode::agent::runtime;

fn main() {
    match AgentConfig::from_args(std::env::args().skip(1)) {
        Ok(cfg) => {
            if let Err(error) = runtime::run(cfg) {
                eprintln!("fatal: {error}");
                std::process::exit(1);
            }
        }
        Err(message) if message == HELP => print!("{HELP}"),
        Err(message) => {
            eprintln!("error: {message}\n");
            print!("{HELP}");
            std::process::exit(2);
        }
    }
}
