use anyhow::Result;
use futures::StreamExt;
use http::{Request, Response};
use log::debug;
use opendal::{
    Buffer, Operator,
    layers::LoggingLayer,
    raw::{HttpBody, HttpClient, HttpFetch},
};
use std::env;

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();

    let scheme = env::var("OPENDAL_TYPE")?.parse()?;
    debug!("current opendal type: {:?}", scheme);

    let prefix = format!("OPENDAL_{scheme}_").to_lowercase();
    let envs: Vec<_> = env::vars()
        .filter_map(|(k, v)| {
            if !k.to_lowercase().starts_with(&prefix) {
                return None;
            }
            Some((k.to_lowercase().trim_start_matches(&prefix).to_string(), v))
        })
        .collect();
    debug!("current loaded env: {:?}", envs);

    let op = Operator::via_iter(scheme, envs)?;
    op.update_http_client(|_| HttpClient::with(Client::default()));

    // Enable this line to get more debug logs from opendal
    // let op = op.layer(LoggingLayer::default());

    let mut lister = op.lister_with("/").recursive(true).await?;

    while let Some(entry) = lister.next().await.transpose()? {
        // Enable this line to get more debug logs from list
        // println!("entry: {:?}", entry);
    }

    Ok(())
}

#[derive(Clone, Default)]
struct Client {
    client: reqwest::Client,
}

impl HttpFetch for Client {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let (parts, body) = req.into_parts();
        debug!(
            "sending request:      \n
            parts:                 \n
                {:?}               \n
            body:                  \n
                {}                 \n",
            parts,
            String::from_utf8_lossy(body.to_vec().as_slice())
        );
        let req = Request::from_parts(parts, body);

        let resp = self.client.fetch(req).await?;
        let (parts, mut body) = resp.into_parts();
        let bs = body.to_buffer().await?;

        debug!(
            "receiving response:   \n
            parts:                 \n
                {:?}               \n
            body:                  \n
                {}                 \n",
            parts,
            String::from_utf8_lossy(bs.to_vec().as_slice())
        );

        let resp = Response::from_parts(
            parts,
            HttpBody::new(
                Box::pin(futures::stream::once(async { Ok::<_, opendal::Error>(bs) })),
                None,
            ),
        );
        Ok(resp)
    }
}
