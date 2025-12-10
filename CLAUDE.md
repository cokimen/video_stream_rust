# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

This is a multi-protocol video streaming server written in Rust supporting both HTTP and RTSP streaming protocols. It serves video files over the network with proper range request support (HTTP) and RTP streaming (RTSP).

**Key technologies:**
- `tokio`: Async runtime
- `hyper`: HTTP server (v1.x with http1 protocol)
- `hyper-util`: Utilities for hyper integration
- `rtsp-types`: RTSP protocol types
- `sdp-types`: SDP (Session Description Protocol) for RTSP
- Async file streaming with `tokio::fs` and channels

## Build and Run Commands

```bash
# Build in debug mode
cargo build

# Build optimized release binary
cargo build --release

# Run HTTP server (default)
cargo run -- --file /path/to/video.mp4

# Run RTSP server
cargo run -- --file /path/to/video.mp4 --protocol rtsp

# Run with custom port
cargo run -- --file /path/to/video.mp4 --port 3000 --protocol http

# Run RTSP on custom port (default RTSP port is 554, but using 8554 for non-root)
cargo run -- --file video.mp4 --protocol rtsp --port 8554

# Run release build
cargo run --release -- --file /path/to/video.mp4 --protocol http

# Check for compilation errors
cargo check

# Show all available options
cargo run -- --help
```

## Architecture

The codebase is organized into three main modules:

### Module Structure

**`main.rs`** - Entry point
- Protocol selection via CLI arguments
- Dispatches to appropriate server module based on `--protocol` flag
- Uses `clap` for argument parsing with `ValueEnum` for protocol selection

**`http_stream_server.rs`** - HTTP streaming module
- Handles HTTP/1.1 with range request support
- Serves a built-in HTML5 video player at `/`
- Video endpoint at `/video`
- Supports HEAD and GET methods

**`rtsp_stream_server.rs`** - RTSP/RTP streaming module
- Implements RTSP protocol (OPTIONS, DESCRIBE, SETUP, PLAY, TEARDOWN)
- Uses RTP for media transport
- SDP generation for session description
- UDP-based streaming with configurable ports

### HTTP Streaming Architecture

**Request Handling Flow**
1. **Main loop** (`start_http_server`): Accepts TCP connections and spawns a task per connection
2. **Request router** (`handle_request`): Routes GET/HEAD requests to appropriate handlers
3. **Video streaming** (`serve_video`): Handles range requests and creates streaming response
4. **File streaming** (`stream_file_range`): Async task that reads file chunks and sends via mpsc channel

**Key Components**
- **ServerState (Arc-wrapped)**: Shared immutable state (file path, size, MIME type, chunk size)
- **Streaming**: Uses `mpsc::channel` to decouple file reading from HTTP response
- **Range Requests**: Parses HTTP Range header (supports `bytes=start-end`, `bytes=start-`, `bytes=-suffix`)

### RTSP Streaming Architecture

**RTSP Protocol Flow**
1. **Connection handling** (`handle_rtsp_connection`): Parses RTSP requests line-by-line
2. **Method handlers**: OPTIONS → DESCRIBE → SETUP → PLAY → TEARDOWN
3. **Session management**: Tracks active sessions with RTP/RTCP port allocations
4. **RTP streaming** (`stream_rtp_data`): Spawned task that sends RTP packets over UDP

**Key Components**
- **RtspSession**: Stores session state (session ID, client/server ports, UDP socket)
- **RtspServerState**: Server-wide state (file path, session map, base RTP port)
- **RTP Packets**: 12-byte RTP header + payload, sent over UDP
- **SDP Generation**: Describes media format for client negotiation

## Client Access

### HTTP Protocol
```bash
# Browser
http://localhost:8080/

# VLC
vlc http://localhost:8080/video

# curl with range request
curl -H "Range: bytes=0-1000" http://localhost:8080/video
```

### RTSP Protocol
```bash
# VLC (recommended client)
vlc rtsp://localhost:8080/video.mp4

# FFplay
ffplay rtsp://localhost:8080/video.mp4
```

## Development Notes

**Adding new HTTP endpoints:** Modify the pattern match in `http_stream_server::handle_request()` at line 118.

**Adding new RTSP methods:** Add handler in `rtsp_stream_server::handle_rtsp_connection()` method match at line 135.

**Changing chunk behavior:** The `chunk_size` is converted from KB to bytes in `ServerState` initialization. Streaming logic uses this in `stream_file_range()`.

**RTSP Session Management:** Sessions are stored in a HashMap with session ID as key. Each session gets dedicated RTP/RTCP ports allocated from `base_rtp_port`.

**Performance tuning:** The release profile uses LTO and opt-level 3 for maximum performance. Adjust `chunk_size` based on network conditions and file size.

**Protocol Selection:** The main function uses pattern matching on the `Protocol` enum to dispatch to the appropriate server module. Both modules expose a similar `start_*_server()` interface.

## Important Implementation Details

**HTTP Async File I/O Pattern**
- Uses `tokio::fs::File` with `AsyncReadExt` and `AsyncSeekExt`
- Reading happens in background task to avoid blocking request handler
- Buffer size controlled by `chunk_size` parameter (default 256KB)
- Client disconnects detected via channel send failure

**RTSP/RTP Streaming Pattern**
- RTSP uses TCP for control messages
- RTP uses UDP for media data
- Each session gets unique UDP socket bound to server RTP port
- RTP packets contain sequence number and timestamp for media sync
- Rate limiting simulates 25fps (40ms delay between packets)

**Error Handling**
- HTTP: Errors caught and converted to 500 Internal Server Error responses
- RTSP: Connection errors logged but don't crash server
- Stream errors logged in spawned tasks
- Client disconnects handled gracefully

**Body Type Handling (HTTP)**
- `BoxBody<Bytes, std::io::Error>`: Type-erased body for different response types
- Helper functions: `full_body()`, `empty_body()` for simple responses
- `StreamBody` for chunked file streaming
