fn main() {
    if let Err(error) = p2p_netcode::hub::run() {
        if error.starts_with("beam-p2p-hub") {
            println!("{error}");
        } else {
            eprintln!("beam-p2p-hub: {error}");
        }
        std::process::exit(1);
    }
}
