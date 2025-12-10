use bytes::Bytes;
use http_body_util::{combinators::BoxBody, BodyExt, Full, StreamBody};
use hyper::body::Frame;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;

/// Shared state across all connections
pub struct ServerState {
    file_path: PathBuf,
    file_size: u64,
    mime_type: String,
    chunk_size: usize,
}

type BoxError = Box<dyn std::error::Error + Send + Sync>;

pub async fn start_http_server(
    file_path: PathBuf,
    host: String,
    port: u16,
    chunk_size: usize,
) -> Result<(), BoxError> {
    // Validate the file exists and get its metadata
    let metadata = tokio::fs::metadata(&file_path).await.map_err(|e| {
        format!("Failed to access file '{}': {}", file_path.display(), e)
    })?;

    if !metadata.is_file() {
        return Err(format!("'{}' is not a file", file_path.display()).into());
    }

    let file_size = metadata.len();

    // Determine MIME type
    let mime_type = mime_guess::from_path(&file_path)
        .first_or_octet_stream()
        .to_string();

    println!("═══════════════════════════════════════════════════════════");
    println!("  HTTP Streaming Server");
    println!("═══════════════════════════════════════════════════════════");
    println!("  File:       {}", file_path.display());
    println!("  Size:       {} bytes ({:.2} MB)", file_size, file_size as f64 / 1_048_576.0);
    println!("  MIME Type:  {}", mime_type);
    println!("  Chunk Size: {} KB", chunk_size);
    println!("═══════════════════════════════════════════════════════════");

    let state = Arc::new(ServerState {
        file_path: file_path.canonicalize()?,
        file_size,
        mime_type,
        chunk_size: chunk_size * 1024, // Convert to bytes
    });

    let addr: SocketAddr = format!("{}:{}", host, port).parse()?;
    let listener = TcpListener::bind(addr).await?;

    println!("  Listening:  http://{}", addr);
    println!("═══════════════════════════════════════════════════════════");
    println!();
    println!("Stream URL: http://{}:{}/video",
        if host == "0.0.0.0" { "localhost" } else { &host },
        port
    );
    println!();

    loop {
        let (stream, remote_addr) = listener.accept().await?;
        let io = TokioIo::new(stream);
        let state = state.clone();

        tokio::task::spawn(async move {
            let service = service_fn(move |req| {
                let state = state.clone();
                async move { handle_request(req, state, remote_addr).await }
            });

            if let Err(err) = http1::Builder::new()
                .serve_connection(io, service)
                .await
            {
                eprintln!("Error serving connection from {}: {}", remote_addr, err);
            }
        });
    }
}

async fn handle_request(
    req: Request<hyper::body::Incoming>,
    state: Arc<ServerState>,
    remote_addr: SocketAddr,
) -> Result<Response<BoxBody<Bytes, std::io::Error>>, std::convert::Infallible> {
    let method = req.method().clone();
    let path = req.uri().path().to_string();

    println!("[{}] {} {}", remote_addr, method, path);

    match (method, path.as_str()) {
        (Method::GET, "/") | (Method::GET, "/index.html") => {
            Ok(serve_index_page(&state))
        }
        (Method::GET, "/video") | (Method::HEAD, "/video") => {
            match serve_video(&req, &state, req.method() == Method::HEAD).await {
                Ok(response) => Ok(response),
                Err(e) => {
                    eprintln!("  ✗ Error serving video: {}", e);
                    Ok(internal_error())
                }
            }
        }
        _ => {
            Ok(not_found())
        }
    }
}

fn serve_index_page(state: &ServerState) -> Response<BoxBody<Bytes, std::io::Error>> {
    let html = format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>MP4 Stream</title>
    <style>
        body {{
            font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif;
            background: #1a1a2e;
            color: #eee;
            display: flex;
            flex-direction: column;
            align-items: center;
            justify-content: center;
            min-height: 100vh;
            margin: 0;
            padding: 20px;
            box-sizing: border-box;
        }}
        h1 {{
            color: #00d9ff;
            margin-bottom: 10px;
        }}
        .info {{
            color: #888;
            margin-bottom: 20px;
            font-size: 14px;
        }}
        video {{
            max-width: 100%;
            max-height: 70vh;
            border-radius: 8px;
            box-shadow: 0 10px 40px rgba(0, 217, 255, 0.2);
        }}
        .stats {{
            margin-top: 20px;
            padding: 15px;
            background: #16213e;
            border-radius: 8px;
            font-family: monospace;
            font-size: 13px;
        }}
    </style>
</head>
<body>
    <h1>🎬 HTTP Streaming Server</h1>
    <p class="info">File: {} | Size: {:.2} MB</p>
    <video controls autoplay>
        <source src="/video" type="{}">
        Your browser does not support the video tag.
    </video>
    <div class="stats">
        <strong>Direct stream URL:</strong> <a href="/video" style="color: #00d9ff">/video</a>
    </div>
</body>
</html>"#,
        state.file_path.file_name().unwrap_or_default().to_string_lossy(),
        state.file_size as f64 / 1_048_576.0,
        state.mime_type
    );

    Response::builder()
        .status(StatusCode::OK)
        .header("Content-Type", "text/html; charset=utf-8")
        .body(full_body(Bytes::from(html)))
        .unwrap()
}

async fn serve_video(
    req: &Request<hyper::body::Incoming>,
    state: &ServerState,
    head_only: bool,
) -> Result<Response<BoxBody<Bytes, std::io::Error>>, BoxError> {
    let file_size = state.file_size;

    // Parse Range header if present
    let range = req
        .headers()
        .get("Range")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| parse_range(s, file_size));

    let (start, end, status) = match range {
        Some((s, e)) => (s, e, StatusCode::PARTIAL_CONTENT),
        None => (0, file_size - 1, StatusCode::OK),
    };

    let content_length = end - start + 1;

    println!(
        "  → Serving bytes {}-{}/{} ({:.2} MB)",
        start,
        end,
        file_size,
        content_length as f64 / 1_048_576.0
    );

    let mut builder = Response::builder()
        .status(status)
        .header("Content-Type", &state.mime_type)
        .header("Content-Length", content_length)
        .header("Accept-Ranges", "bytes")
        .header("Connection", "keep-alive")
        .header("Cache-Control", "no-cache");

    if status == StatusCode::PARTIAL_CONTENT {
        builder = builder.header(
            "Content-Range",
            format!("bytes {}-{}/{}", start, end, file_size),
        );
    }

    if head_only {
        return Ok(builder.body(empty_body()).unwrap());
    }

    // Create streaming body
    let file_path = state.file_path.clone();
    let chunk_size = state.chunk_size;

    let (tx, rx) = mpsc::channel::<Result<Frame<Bytes>, std::io::Error>>(4);

    // Spawn task to read and stream file chunks
    tokio::spawn(async move {
        if let Err(e) = stream_file_range(file_path, start, end, chunk_size, tx).await {
            eprintln!("  ✗ Stream error: {}", e);
        }
    });

    let stream = ReceiverStream::new(rx);
    let body = StreamBody::new(stream);

    Ok(builder.body(BoxBody::new(body)).unwrap())
}

async fn stream_file_range(
    path: PathBuf,
    start: u64,
    end: u64,
    chunk_size: usize,
    tx: mpsc::Sender<Result<Frame<Bytes>, std::io::Error>>,
) -> Result<(), BoxError> {
    let mut file = File::open(&path).await?;
    file.seek(std::io::SeekFrom::Start(start)).await?;

    let mut remaining = (end - start + 1) as usize;
    let mut buffer = vec![0u8; chunk_size];

    while remaining > 0 {
        let to_read = remaining.min(chunk_size);
        let bytes_read = file.read(&mut buffer[..to_read]).await?;

        if bytes_read == 0 {
            break;
        }

        let chunk = Bytes::copy_from_slice(&buffer[..bytes_read]);
        if tx.send(Ok(Frame::data(chunk))).await.is_err() {
            // Client disconnected
            break;
        }

        remaining -= bytes_read;
    }

    Ok(())
}

/// Parse HTTP Range header
/// Supports: bytes=start-end, bytes=start-, bytes=-suffix
fn parse_range(range_header: &str, file_size: u64) -> Option<(u64, u64)> {
    let range_header = range_header.strip_prefix("bytes=")?;

    // Handle multiple ranges - we only support single range
    let range = range_header.split(',').next()?.trim();

    if let Some(suffix) = range.strip_prefix('-') {
        // bytes=-500 means last 500 bytes
        let suffix_len: u64 = suffix.parse().ok()?;
        let start = file_size.saturating_sub(suffix_len);
        return Some((start, file_size - 1));
    }

    let parts: Vec<&str> = range.splitn(2, '-').collect();
    if parts.len() != 2 {
        return None;
    }

    let start: u64 = parts[0].parse().ok()?;

    let end = if parts[1].is_empty() {
        // bytes=500- means from 500 to end
        file_size - 1
    } else {
        parts[1].parse().ok()?
    };

    // Validate range
    if start > end || start >= file_size {
        return None;
    }

    // Clamp end to file size
    let end = end.min(file_size - 1);

    Some((start, end))
}

fn not_found() -> Response<BoxBody<Bytes, std::io::Error>> {
    Response::builder()
        .status(StatusCode::NOT_FOUND)
        .header("Content-Type", "text/plain")
        .body(full_body(Bytes::from("404 Not Found")))
        .unwrap()
}

fn internal_error() -> Response<BoxBody<Bytes, std::io::Error>> {
    Response::builder()
        .status(StatusCode::INTERNAL_SERVER_ERROR)
        .header("Content-Type", "text/plain")
        .body(full_body(Bytes::from("500 Internal Server Error")))
        .unwrap()
}

fn empty_body() -> BoxBody<Bytes, std::io::Error> {
    Full::new(Bytes::new())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "infallible"))
        .boxed()
}

fn full_body(data: Bytes) -> BoxBody<Bytes, std::io::Error> {
    Full::new(data)
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::Other, "infallible"))
        .boxed()
}
