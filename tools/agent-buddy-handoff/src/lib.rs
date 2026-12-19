//! Connection-owned IPC shared by the standalone observer and DCC Buddy.
use serde_json::{json,Value};
type Result<T> = std::result::Result<T,&'static str>;
fn valid(name:&str)->bool{
    (1..=128).contains(&name.len()) && name.bytes().all(|c|c.is_ascii_alphanumeric()||matches!(c,b'-'|b'_'))
}
mod buddy;
pub use buddy::Buddy;
