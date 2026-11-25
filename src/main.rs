mod cli;

fn main() {
    let status = match cli::run() {
        Ok(status) => status,
        Err(error) => {
            eprintln!("coldspool: {error}");
            error.exit_code()
        }
    };
    std::process::exit(status);
}
