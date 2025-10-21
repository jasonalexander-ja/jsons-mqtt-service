use mosquitto_rs::{Client, QoS, Event};
use serde::{Deserialize, Serialize};
use log::{error, warn, info};


const DISCORD_MESSAGE: &'static str = "nh/discord/json/rx";


#[derive(Serialize, Deserialize, Debug, Default, Clone)]
struct Message {
    content: String
}

#[derive(Serialize, Deserialize, Debug, Default, Clone)]
pub struct Assembly {
    pub listing: String,
    pub og_notation: bool
}

#[tokio::main]
async fn main() -> Result<(), mosquitto_rs::Error> {
    colog::init();
    let client = Client::with_auto_id()?;
    let _ = client.connect("10.0.0.4", 
        1883,
        std::time::Duration::from_secs(5), 
        None
    ).await?;

    let subscriptions = client.subscriber().unwrap();
    info!("Started");

    client.subscribe(DISCORD_MESSAGE, QoS::AtMostOnce).await?;
    info!("Subscribed to `{}`", DISCORD_MESSAGE);


    loop {
        match subscriptions.recv().await {
            Ok(Event::Message(m)) if m.topic == DISCORD_MESSAGE => 
                handle_discord_message(m.payload).await,
            _ => ()
        }
    }
}


async fn handle_discord_message(payload: Vec<u8>) {
    let s = match str::from_utf8(&payload) {
        Ok(v) => 
            if let Ok(v) = serde_json::from_str::<Message>(v) { v.content } 
            else { return },
        Err(_) => return,
    };
    let message = match s.trim().strip_prefix("!baby-emu") {
        Some(s) => s.trim(),
        None => return
    };
    let (content, og_notation) = match message.strip_prefix("ogn") {
        Some(s) => (s.trim(), true),
        None => (message, false)
    };
    if message.starts_with("cancel") {
        return send_cancel().await;
    }
    let asm = Assembly {
        og_notation,
        listing: content.replace("```asm", "")
            .replace("```", "")
            .trim()
            .to_owned()
    };
    let client = reqwest::Client::new();
    let res = client.post("http://10.0.0.179/assemble_run")
        .json(&asm)
        .send()
        .await;
    let e = if let Err(e) = res {
        e
    } else { return };
    handle_api_assemble_error(e);
}

async fn send_cancel() {
    let client = reqwest::Client::new();
    let res = client.post("http://10.0.0.179/cancel")
        .send()
        .await;
    let e = if let Err(e) = res {
        e
    } else { return };
    match e.status() {
        Some(e) => error!("API server failed with:\r\n{}", e),
        None => error!("reqwest error: {}", e)
    }
}

fn handle_api_assemble_error(e: reqwest::Error) {
    let status = if let Some(stat) = e.status() { stat } else {
        error!("reqwest error: {}", e);
        return;
    };
    match status.as_u16() {
        423 => warn!("Attempted to send a run to API server when emulation is already running. "),
        400 => warn!("Error assembling listing. \r\n{}", e),
        _ => error!("Problem when calling API server: \r\n{}", e)
    }
}
