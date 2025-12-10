mod http_stream_server;
mod rtsp_stream_server;
mod chunk_processor;

use clap::{Parser, ValueEnum};
use std::path::PathBuf;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Streaming protocol selection
#[derive(Debug, Clone, ValueEnum)]
enum Protocol {
    /// HTTP streaming with range request support
    Http,
    /// RTSP/RTP streaming protocol
    Rtsp,
}

/// Multi-Protocol Video Streaming Server - Supports HTTP and RTSP streaming
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
struct Args {
    /// Path to the video file to stream
    #[arg(short, long)]
    file: PathBuf,

    /// Streaming protocol to use
    #[arg(short, long, value_enum, default_value = "http")]
    protocol: Protocol,

    /// Port to listen on
    #[arg(short = 'P', long, default_value = "8080")]
    port: u16,

    /// Host address to bind to
    #[arg(long, default_value = "0.0.0.0")]
    host: String,

    /// Chunk size for streaming (in KB)
    #[arg(long, default_value = "256")]
    chunk_size: usize,
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let args = Args::parse();

    println!("═══════════════════════════════════════════════════════════");
    println!("  Multi-Protocol Video Streaming Server");
    println!("═══════════════════════════════════════════════════════════");
    println!("  Protocol:   {:?}", args.protocol);
    println!("═══════════════════════════════════════════════════════════");
    println!();

    match args.protocol {
        Protocol::Http => {
            http_stream_server::start_http_server(
                args.file,
                args.host,
                args.port,
                args.chunk_size,
            )
            .await?;
        }
        Protocol::Rtsp => {
            rtsp_stream_server::start_rtsp_server(
                args.file,
                args.host,
                args.port,
                args.chunk_size,
            )
            .await?;
        }
    }

    Ok(())
}
