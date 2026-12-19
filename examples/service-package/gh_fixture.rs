//! Local test double for the single gh read allowed by the smoke harness.
//! This executable has no network access code and never prints credentials.
fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args
        != [
            "api",
            "--hostname",
            "github.com",
            "--method",
            "GET",
            "/repos/dcc-mcp/cuemesh/pulls?state=open&per_page=20",
            "--jq",
            "map({number,title,state})",
        ]
        || std::env::var_os("GH_TOKEN").is_none()
    {
        std::process::exit(1);
    }
    println!(r#"[{{"number":1,"title":"Local fixture","state":"open"}}]"#);
}
