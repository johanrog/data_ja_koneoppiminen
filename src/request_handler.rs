use hyper::{Body, Method, Request, Response, StatusCode};
use hyper::body::HttpBody;
use serde::Deserialize;
use serde_json;
use std::sync::{Arc, Mutex};
use std::collections::HashSet;
use crate::Payload;

pub type EnabledIds = Arc<Mutex<HashSet<String>>>;
pub type Measurements = Arc<Mutex<Vec<Payload>>>;

#[derive(Deserialize)]
pub struct DatabaseWriteEnableCommand {
    id: String,
    enabled: bool,
    password: String,
}

#[derive(Clone)]
pub struct RequestHandler {
    enabled_ids: EnabledIds,
    db_writes_password: String,
    graph_url: String,
    measurements: Measurements,
}

impl RequestHandler {
    pub fn new(
        enabled_ids: EnabledIds,
        db_writes_password: String,
        graph_url: String, 
        measurements: Measurements
    ) -> Self {
        Self {
            enabled_ids,
            db_writes_password,
            graph_url,
            measurements,
        }
    }

    pub async fn route(&mut self, req: Request<Body>) -> Result<Response<Body>, hyper::Error> {
        match (req.method(), req.uri().path()) {
            (&Method::GET, "/") => {
                // generate a simple html document based on db write status, the graph link and recent measurements
//                let writes_enabled = self.db_writes_enabled.lock().unwrap();
                let enabled_ids = match self.enabled_ids.lock() {
                    Ok(ids) => ids.clone(),
                    _ => HashSet::new(),
                };

                let measurements = self.measurements.lock().unwrap();
                let body = {
                    if let Some(last) = measurements.last() {
                        Body::from(format!(
                            r#"<!DOCTYPE html>
                            <html>
                            <p>Enabled IDs: {:?} </p>
                            <p><a href="{:}">View graphs</a><p>
                            <p>Last measurement: {:} </p>
                            </html>"#
                            , enabled_ids, self.graph_url, last)
                        )
                    } else {
                        Body::from(format!(
                            r#"<!DOCTYPE html>
                            <html>
                            <p>Enabled IDs: {:?} </p
                            <p><a href="{:}">View graphs</a><p>
                            </html>"#
                            , enabled_ids, self.graph_url)
                        )
                    }
                };

                let response = Response::builder()
                    .status(200)
                    .header("Content-Type", "text/html; charset=utf-8")
                    .body(body)
                    .unwrap();
                Ok(response)
            },
            (&Method::POST, "/") => {
                // limit request body size
                let upper = req.body().size_hint().upper().unwrap_or(u64::MAX);
                if upper > 1024 * 2 {
                    let mut resp = Response::new(Body::from("Body too large"));
                    *resp.status_mut() = hyper::StatusCode::PAYLOAD_TOO_LARGE;
                    return Ok(resp);
                }
                // await the whole request body
                let whole_body = hyper::body::to_bytes(req.into_body()).await?;
                // try to deserialize json payload
                match serde_json::from_slice::<DatabaseWriteEnableCommand>(&whole_body) {
                    Ok(command) => {
                        if command.password == self.db_writes_password {
                            if let Ok(mut ids) = self.enabled_ids.lock() {
                                if command.writing_enabled {
                                    ids.insert(command.id.clone());
                                    return Ok(Response::new(Body::from(format!("Writing enabled for ID '{:}'\n", command.id))));
                                } else {
                                    ids.remove(&command.id);
                                    return Ok(Response::new(Body::from(format!("Writing disabled for ID '{:}'\n", command.id))));
                                }
                            }
                            Ok(Response::new(Body::from("Command failed")))
                        } else {
                            Ok(Response::new(Body::from("Wrong password")))
                        }
                    },
                    Err(_) => {
                        Ok(Response::new(Body::from("Invalid POST data")))
                    },
                }
            },
            _ => {
                let mut not_found = Response::default();
                *not_found.status_mut() = StatusCode::NOT_FOUND;
                Ok(not_found)
            }
        }
    }
}
