use actix_web::{web, App, HttpServer, HttpResponse, Responder};
use actix_cors::Cors;
use actix_files::Files;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tokio::time::{sleep, Duration};
use chrono::{DateTime, Utc};

// --- CONFIGURATION ---
const BASE_URL: &str = "https://api.mail.tm";
const PASSWORD: &str = "SecurePass123!";
const CLEANUP_INTERVAL_SECS: u64 = 30;
const MAX_INBOX_MESSAGES: usize = 50;
// --- END CONFIGURATION ---

type SharedState = Arc<RwLock<AppState>>;

#[derive(Clone)]
struct AppState {
    accounts: HashMap<String, AccountData>,
    http_client: Client,
}

#[derive(Clone)]
struct AccountData {
    #[allow(dead_code)]
    email: String,
    token: String,
    expires_at: DateTime<Utc>,
    #[allow(dead_code)]
    created_at: DateTime<Utc>,
    #[allow(dead_code)]
    duration_minutes: u32,
}

#[derive(Deserialize)]
struct CreateMailRequest {
    #[serde(default = "default_duration")]
    duration_minutes: u32,
}

fn default_duration() -> u32 { 10 }

#[derive(Serialize)]
struct CreateMailResponse {
    email: String,
    expires_at: String,
    duration_minutes: u32,
}

#[derive(Serialize)]
struct AccountPayload<'a> {
    address: &'a str,
    password: &'a str,
}

#[derive(Deserialize)]
struct DomainResponse {
    #[serde(rename = "hydra:member")]
    members: Vec<DomainMember>,
}

#[derive(Deserialize)]
struct DomainMember {
    domain: String,
}

#[derive(Deserialize)]
struct TokenResponse {
    token: String,
}

#[derive(Deserialize)]
struct MessagesResponse {
    #[serde(rename = "hydra:member")]
    members: Vec<Message>,
}

#[derive(Deserialize, Serialize, Clone)]
struct Message {
    id: String,
    #[serde(rename = "from")]
    sender: Option<MessageAddress>,
    to: Vec<MessageAddress>,
    subject: String,
    intro: Option<String>,
    #[serde(rename = "createdAt")]
    created_at: String,
    seen: bool,
}

#[derive(Deserialize, Serialize, Clone)]
struct MessageAddress {
    address: String,
    name: Option<String>,
}

#[derive(Deserialize)]
struct InboxRequest {
    email: String,
}

#[derive(Deserialize)]
struct MessageRequest {
    email: String,
    message_id: String,
}

async fn get_domain(client: &Client) -> Result<String, String> {
    let response = client
        .get(format!("{}/domains", BASE_URL))
        .send()
        .await
        .map_err(|e| format!("Failed to fetch domains: {}", e))?;

    if !response.status().is_success() {
        return Err(format!("Domain fetch failed: {}", response.status()));
    }

    let domain_data: DomainResponse = response
        .json()
        .await
        .map_err(|e| format!("Failed to parse domain: {}", e))?;

    domain_data
        .members
        .first()
        .map(|d| d.domain.clone())
        .ok_or_else(|| "No domains available".to_string())
}

async fn create_account(client: &Client, domain: &str) -> Result<(String, String), String> {
    let unique_id = fastrand::u32(10000..99999);
    let username = format!("tmp_{}", unique_id);
    let email = format!("{}@{}", username, domain);

    let payload = AccountPayload {
        address: &email,
        password: PASSWORD,
    };

    // Create account
    let account_res = client
        .post(&format!("{}/accounts", BASE_URL))
        .json(&payload)
        .send()
        .await
        .map_err(|e| format!("Account creation failed: {}", e))?;

    if !account_res.status().is_success() {
        let error_text = account_res.text().await.unwrap_or_default();
        return Err(format!("Account creation failed: {}", error_text));
    }

    // Get token
    sleep(Duration::from_millis(500)).await;

    let token_res = client
        .post(&format!("{}/token", BASE_URL))
        .json(&payload)
        .send()
        .await
        .map_err(|e| format!("Token generation failed: {}", e))?;

    if !token_res.status().is_success() {
        return Err(format!("Token generation failed: {}", token_res.status()));
    }

    let token_data: TokenResponse = token_res
        .json()
        .await
        .map_err(|e| format!("Failed to parse token: {}", e))?;

    Ok((email, token_data.token))
}

async fn create_mail(
    state: web::Data<SharedState>,
    info: web::Json<CreateMailRequest>,
) -> impl Responder {
    let duration = info.duration_minutes.clamp(1, 1440);
    let client = state.read().await.http_client.clone();

    let domain = match get_domain(&client).await {
        Ok(d) => d,
        Err(e) => return HttpResponse::InternalServerError().json(serde_json::json!({
            "error": e
        })),
    };

    let (email, token) = match create_account(&client, &domain).await {
        Ok(data) => data,
        Err(e) => return HttpResponse::InternalServerError().json(serde_json::json!({
            "error": e
        })),
    };

    let created_at = Utc::now();
    let expires_at = created_at + chrono::Duration::minutes(duration as i64);

    let account_data = AccountData {
        email: email.clone(),
        token,
        expires_at,
        created_at,
        duration_minutes: duration,
    };

    state.write().await.accounts.insert(email.clone(), account_data);

    println!("✅ Created email: {} (expires in {} min)", email, duration);

    HttpResponse::Ok().json(CreateMailResponse {
        email,
        expires_at: expires_at.to_rfc3339(),
        duration_minutes: duration,
    })
}

async fn get_inbox(
    state: web::Data<SharedState>,
    info: web::Json<InboxRequest>,
) -> impl Responder {
    let state_read = state.read().await;

    let account = match state_read.accounts.get(&info.email) {
        Some(acc) => {
            if Utc::now() > acc.expires_at {
                return HttpResponse::Gone().json(serde_json::json!({
                    "error": "Email has expired"
                }));
            }
            acc.clone()
        },
        None => return HttpResponse::NotFound().json(serde_json::json!({
            "error": "Email not found"
        })),
    };

    let client = state_read.http_client.clone();
    drop(state_read);

    let response = match client
        .get(format!("{}/messages", BASE_URL))
        .header("Authorization", format!("Bearer {}", account.token))
        .send()
        .await {
        Ok(res) => res,
        Err(e) => return HttpResponse::InternalServerError().json(serde_json::json!({
            "error": format!("Failed to fetch messages: {}", e)
        })),
    };

    if !response.status().is_success() {
        return HttpResponse::InternalServerError().json(serde_json::json!({
            "error": format!("Failed to fetch messages: {}", response.status())
        }));
    }

    let messages: MessagesResponse = match response.json().await {
        Ok(data) => data,
        Err(e) => return HttpResponse::InternalServerError().json(serde_json::json!({
            "error": format!("Failed to parse messages: {}", e)
        })),
    };

    // Process messages to handle missing sender data
    let processed_messages: Vec<Message> = messages.members
        .into_iter()
        .take(MAX_INBOX_MESSAGES)
        .map(|mut msg| {
            // Handle missing sender information
            if let Some(sender) = &msg.sender {
                if sender.address.is_empty() {
                    msg.sender = Some(MessageAddress {
                        address: "unknown@example.com".to_string(),
                        name: Some("Unknown Sender".to_string()),
                    });
                }
            } else {
                msg.sender = Some(MessageAddress {
                    address: "unknown@example.com".to_string(),
                    name: Some("Unknown Sender".to_string()),
                });
            }

            // Ensure subject has a default value if empty
            if msg.subject.is_empty() {
                msg.subject = "(No Subject)".to_string();
            }

            msg
        })
        .collect();

    HttpResponse::Ok().json(serde_json::json!({
        "messages": processed_messages,
        "expires_at": account.expires_at.to_rfc3339(),
        "time_remaining_seconds": (account.expires_at - Utc::now()).num_seconds(),
    }))
}

async fn get_message(
    state: web::Data<SharedState>,
    info: web::Json<MessageRequest>,
) -> impl Responder {
    let state_read = state.read().await;

    let account = match state_read.accounts.get(&info.email) {
        Some(acc) => {
            if Utc::now() > acc.expires_at {
                return HttpResponse::Gone().json(serde_json::json!({
                    "error": "Email has expired"
                }));
            }
            acc.clone()
        },
        None => return HttpResponse::NotFound().json(serde_json::json!({
            "error": "Email not found"
        })),
    };

    let client = state_read.http_client.clone();
    drop(state_read);

    let response = match client
        .get(format!("{}/messages/{}", BASE_URL, info.message_id))
        .header("Authorization", format!("Bearer {}", account.token))
        .send()
        .await {
        Ok(res) => res,
        Err(e) => return HttpResponse::InternalServerError().json(serde_json::json!({
            "error": format!("Failed to fetch message: {}", e)
        })),
    };

    if !response.status().is_success() {
        return HttpResponse::NotFound().json(serde_json::json!({
            "error": "Message not found"
        }));
    }

    // Parse as serde_json::Value to see the actual structure
    let raw_json: serde_json::Value = match response.json().await {
        Ok(data) => data,
        Err(e) => return HttpResponse::InternalServerError().json(serde_json::json!({
            "error": format!("Failed to parse message: {}", e)
        })),
    };

    println!("Raw message response: {}", serde_json::to_string_pretty(&raw_json).unwrap_or_default());

    // Parse the message with improved content extraction
    let message_detail = parse_message_detail_complete(&raw_json);

    HttpResponse::Ok().json(message_detail)
}

// Complete message parser that extracts all available content
fn parse_message_detail_complete(raw_json: &serde_json::Value) -> serde_json::Value {
    let mut message = serde_json::json!({});

    // Extract basic fields
    if let Some(id) = raw_json.get("id").and_then(|v| v.as_str()) {
        message["id"] = serde_json::Value::String(id.to_string());
    }

    if let Some(subject) = raw_json.get("subject").and_then(|v| v.as_str()) {
        message["subject"] = serde_json::Value::String(subject.to_string());
    } else {
        message["subject"] = serde_json::Value::String("(No Subject)".to_string());
    }

    if let Some(created_at) = raw_json.get("createdAt").and_then(|v| v.as_str()) {
        message["createdAt"] = serde_json::Value::String(created_at.to_string());
    }

    if let Some(seen) = raw_json.get("seen").and_then(|v| v.as_bool()) {
        message["seen"] = serde_json::Value::Bool(seen);
    }

    // Extract sender information - FIXED: Use direct extraction
    if let Some(from_obj) = raw_json.get("from").and_then(|v| v.as_object()) {
        let address = from_obj.get("address")
            .and_then(|v| v.as_str())
            .unwrap_or("unknown@example.com")
            .to_string();
        let name = from_obj.get("name")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());

        message["from"] = serde_json::json!({
            "address": address,
            "name": name
        });
    } else {
        message["from"] = serde_json::json!({
            "address": "unknown@example.com",
            "name": "Unknown Sender"
        });
    }

    // Extract recipients - FIXED: Use direct extraction
    if let Some(to_array) = raw_json.get("to").and_then(|v| v.as_array()) {
        let to_addresses: Vec<serde_json::Value> = to_array
            .iter()
            .filter_map(|addr| {
                if let Some(addr_obj) = addr.as_object() {
                    let address = addr_obj.get("address")
                        .and_then(|v| v.as_str())
                        .unwrap_or("unknown@example.com")
                        .to_string();
                    let name = addr_obj.get("name")
                        .and_then(|v| v.as_str())
                        .map(|s| s.to_string());

                    Some(serde_json::json!({
                        "address": address,
                        "name": name
                    }))
                } else {
                    None
                }
            })
            .collect();
        message["to"] = serde_json::Value::Array(to_addresses);
    } else {
        message["to"] = serde_json::json!([]);
    }

    // Extract intro/preview text
    if let Some(intro) = raw_json.get("intro").and_then(|v| v.as_str()) {
        message["intro"] = serde_json::Value::String(intro.to_string());
    } else {
        message["intro"] = serde_json::Value::Null;
    }

    // Extract text content
    message["text"] = extract_text_content(raw_json);

    // Extract HTML content
    message["html"] = extract_html_content(raw_json);

    message
}

fn extract_text_content(raw_json: &serde_json::Value) -> serde_json::Value {
    // Try multiple possible field names for text content
    let possible_fields = ["text", "body", "textBody", "content", "message"];

    for field in possible_fields.iter() {
        if let Some(text) = raw_json.get(*field).and_then(|v| v.as_str()) {
            if !text.trim().is_empty() {
                return serde_json::Value::String(text.to_string());
            }
        }
    }

    serde_json::Value::Null
}

fn extract_html_content(raw_json: &serde_json::Value) -> serde_json::Value {
    // Try multiple possible field names for HTML content
    let possible_fields = ["html", "htmlBody", "bodyHtml", "contentHtml"];

    for field in possible_fields.iter() {
        if let Some(html_value) = raw_json.get(*field) {
            // Handle array of HTML strings
            if let Some(html_array) = html_value.as_array() {
                let html_strings: Vec<serde_json::Value> = html_array
                    .iter()
                    .filter_map(|v| v.as_str().map(|s| serde_json::Value::String(s.to_string())))
                    .collect();
                if !html_strings.is_empty() {
                    return serde_json::Value::Array(html_strings);
                }
            }
            // Handle single HTML string
            else if let Some(html_str) = html_value.as_str() {
                if !html_str.trim().is_empty() {
                    return serde_json::Value::Array(vec![serde_json::Value::String(html_str.to_string())]);
                }
            }
        }
    }

    serde_json::Value::Array(vec![])
}

async fn cleanup_expired_accounts(state: SharedState) {
    loop {
        sleep(Duration::from_secs(CLEANUP_INTERVAL_SECS)).await;

        let mut state_write = state.write().await;
        let now = Utc::now();
        let before_count = state_write.accounts.len();

        state_write.accounts.retain(|email, account| {
            if now > account.expires_at {
                println!("🗑️  Cleaned up expired email: {}", email);
                false
            } else {
                true
            }
        });

        let removed = before_count - state_write.accounts.len();
        if removed > 0 {
            println!("🧹 Cleanup: removed {} expired account(s)", removed);
        }
    }
}

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    println!("🚀 Starting TempMail Server on http://127.0.0.1:8080");

    let client = Client::builder()
        .timeout(Duration::from_secs(30))
        .build()
        .unwrap_or_else(|_| Client::new());

    let state = Arc::new(RwLock::new(AppState {
        accounts: HashMap::new(),
        http_client: client,
    }));

    let cleanup_state = state.clone();
    tokio::spawn(async move {
        cleanup_expired_accounts(cleanup_state).await;
    });

    HttpServer::new(move || {
        let cors = Cors::default()
            .allow_any_origin()
            .allowed_methods(vec!["POST", "GET", "OPTIONS"])
            .allowed_headers(vec!["Content-Type"])
            .max_age(3600);

        App::new()
            .wrap(cors)
            .app_data(web::Data::new(state.clone()))
            .service(
                web::scope("/api")
                    .route("/create", web::post().to(create_mail))
                    .route("/inbox", web::post().to(get_inbox))
                    .route("/message", web::post().to(get_message))
            )
            .service(Files::new("/", "./static").index_file("index.html"))
    })
        .bind(("127.0.0.1", 8080))?
        .run()
        .await
}