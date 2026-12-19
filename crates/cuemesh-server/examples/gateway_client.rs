//! Run with vx cargo run -p cuemesh-server --example gateway_client.
use reqwest::{Client, Url};
use serde_json::{json, Value};
use std::{env, error::Error, time::Duration};

struct GatewayClient {
    client: Client,
    base: Url,
    key: String,
}

impl GatewayClient {
    fn from_env() -> Result<Self, Box<dyn Error>> {
        let port = env::var("CUEMESH_PORT")
            .unwrap_or_else(|_| "7474".into())
            .parse::<u16>()?;
        Ok(Self {
            client: Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .retry(reqwest::retry::never())
                .timeout(Duration::from_secs(30))
                .build()?,
            base: Url::parse(&format!("http://127.0.0.1:{port}/v1/services"))?,
            key: env::var("CUEMESH_APP_KEY")?,
        })
    }

    async fn call(
        &self,
        alias: &str,
        operation: &str,
        input: Value,
    ) -> Result<Value, Box<dyn Error>> {
        let catalog: Value = self
            .client
            .get(self.base.clone())
            .bearer_auth(&self.key)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        if !catalog["data"].as_array().is_some_and(|routes| {
            routes.iter().any(|r| {
                r["alias"] == alias
                    && r["capabilities"]
                        .as_array()
                        .is_some_and(|ops| ops.iter().any(|op| op == operation))
            })
        }) {
            return Err("Missing capability grant".into());
        }
        let mut url = self.base.clone();
        url.path_segments_mut()
            .expect("HTTP base")
            .extend([alias, operation]);
        Ok(self
            .client
            .post(url)
            .bearer_auth(&self.key)
            .json(&input)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let gateway = GatewayClient::from_env()?;
    let op = env::var("CUEMESH_OPERATION").unwrap_or_else(|_| "echo.read".into());
    let result = gateway.call("sample", &op, json!({"text":"hello"})).await?;
    if result["echo"] != "hello" {
        return Err("Unexpected plugin result".into());
    }
    println!("Gateway echo passed");
    Ok(())
}
