use rumqttc::{MqttOptions, AsyncClient, Event, Incoming, QoS};
use influxdb2::{Client, models::DataPoint};
use tokio::time::{sleep, Duration};
use tokio::task;
use hyper::service::{make_service_fn, service_fn};
use hyper::Server;
use serde::Deserialize;
use serde_json;
use chrono::{Utc, TimeZone};
use futures::stream;
use std::sync::{Arc, Mutex};
use std::{fs, fmt};
use std::collections::HashSet;

mod request_handler;
use request_handler::RequestHandler;

const MAX_LOCAL_MEASUREMENTS: usize = 12;

#[derive(Clone, Deserialize)]
struct Config {
    mqtt_broker: String,
    mqtt_topic: String,
    mqtt_user: String,
    mqtt_password: String,
    db_url: String,
    db_org: String,
    db_bucket: String,
    db_token: String,
    db_measurement: String,
    db_ids: HashSet<String>,
    graph_url: String,
    write_password: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct Payload {
    #[serde(alias = "id")]
    id: String,
    #[serde(alias = "person count", alias= "pCount")]
    p_count: i64,
    #[serde(default="get_timestamp")]
    time: i64,
}

impl fmt::Display for Payload {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "time: {:}, id: {:}, p_count: {:}", Utc.timestamp_nanos(self.time), self.id, self.p_count)
    }
}

fn get_timestamp() -> i64 {
    Utc::now().timestamp_nanos_opt().unwrap()
}

#[tokio::main]
async fn main() {
    let Ok(config_string) = fs::read_to_string("config.json") else {
        eprintln!("Config file not found");
        return;
    };

    let Ok(config) = serde_json::from_str::<Config>(&config_string) else {
        eprintln!("Config file not valid");
        return;
    };
    
    let enabled_ids = Arc::new(Mutex::new(config.db_ids.clone()));
    let measurements = Arc::new(Mutex::new(Vec::with_capacity(MAX_LOCAL_MEASUREMENTS)));
    
    // http server setup
    let http_handler = RequestHandler::new(
        enabled_ids.clone(), 
        config.write_password.clone(),
        config.graph_url.clone(),
        measurements.clone()
    );

    let http_addr = ([0, 0, 0, 0], 8080).into();
    // create the http service
    let http_service = make_service_fn(move |_| {
        let handler = http_handler.clone();
        async move {
            Ok::<_, hyper::Error>(service_fn(move |req| {
                let mut handler = handler.clone();
                async move { handler.route(req).await }
            }))
        }
    });

    let http_server = Server::bind(&http_addr).serve(http_service);

    println!("Listening on http://{}", http_addr);

    // spawn the http server in a new task
    task::spawn(async move {
        if let Err(e) = http_server.await {
            eprintln!("Server error: {:}", e);
        }
    });

    // mqtt client setup
    let mut mqtt_options = MqttOptions::new("sp-rumqtt", config.mqtt_broker.clone(), 1883);
    mqtt_options.set_credentials(config.mqtt_user.clone(), config.mqtt_password.clone());

    let (client, mut eventloop) = AsyncClient::new(mqtt_options, 10);

    loop {
        match eventloop.poll().await {
            Ok(notification) => {
                // ignore outgoing events
                let Event::Incoming(incoming) = &notification else {
                    continue;
                };

                match incoming {
                    Incoming::ConnAck(_) => {
                        println!("mqtt: Connected");
                        let client_clone = client.clone();
                        let topic = config.mqtt_topic.clone();
                        // subscribe to the topic, new task maybe not necessary?
                        task::spawn(async move {
                            match client_clone.subscribe(topic, QoS::AtMostOnce).await {
                                Ok(..) => println!("mqtt: Subscribe sent"),
                                Err(e) => eprintln!("mqtt: Subscribe send failed: {:?}", e),
                            }
                        });
                    },
                    Incoming::SubAck(_) => println!("mqtt: Subscribed"),
                    Incoming::Publish(publish) => {
                        println!("mqtt: Publish");

                        let Ok(payload) = serde_json::from_slice::<Payload>(&publish.payload) else {
                            eprintln!("mqtt: payload not recognized:\n {:?}", publish.payload);
                            continue;
                        };

                        println!("{:}", payload);

                        if !enabled_ids.lock().unwrap().contains(&payload.id) {
                            eprintln!("ID not enabled, skipping");
                            continue;
                        }

                        if let Ok(mut m) = measurements.lock() {
                            if m.len() == MAX_LOCAL_MEASUREMENTS {
                                m.remove(0);
                            }

                            m.push(payload.clone());
                        }
                        
                        let config_clone = config.clone();
                        // do the database write in a new task
                        task::spawn(async move {
                            let influxdb_client = Client::new(config_clone.db_url, config_clone.db_org, config_clone.db_token);

                            let data_point = vec![DataPoint::builder(config_clone.db_measurement)
                                .tag("id", payload.id)
                                .field("p_count", payload.p_count)
                                .timestamp(payload.time)
                                .build()
                                .unwrap()];

                            match influxdb_client.write(&config_clone.db_bucket, stream::iter(data_point)).await {
                                Ok(_) => println!("Database write ok!"),
                                Err(e) => eprintln!("Database write failed: {:}", e),
                            }
                        });
                    },
                    // ignore other incoming events
                    _ => (),
                }
            },
            Err(e) => {
                println!("mqtt: {e}");
                // retry connection after 5 seconds
                sleep(Duration::from_secs(5)).await;
            },
        }
    }
}

