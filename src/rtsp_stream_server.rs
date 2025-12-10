use std::collections::HashMap;
use std::fs::File as StdFile;
use std::io::BufReader;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::Mutex;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// RTSP Session state
struct RtspSession {
    session_id: String,
    client_rtp_port: u16,
    client_rtcp_port: u16,
    server_rtp_port: u16,
    server_rtcp_port: u16,
    rtp_socket: Arc<UdpSocket>,
    is_playing: bool,
}

/// Video track information extracted from MP4
#[derive(Clone)]
struct VideoTrackInfo {
    track_id: u32,
    timescale: u32,
    duration: u64,
    width: u16,
    height: u16,
    sps: Vec<u8>,  // Sequence Parameter Set
    pps: Vec<u8>,  // Picture Parameter Set
    profile_level_id: String,
}

/// Server state
pub struct RtspServerState {
    file_path: PathBuf,
    file_size: u64,
    video_info: Option<VideoTrackInfo>,
    sessions: Arc<Mutex<HashMap<String, RtspSession>>>,
    base_rtp_port: u16,
}

pub async fn start_rtsp_server(
    file_path: PathBuf,
    host: String,
    port: u16,
    _chunk_size: usize,
) -> Result<(), BoxError> {
    // Validate the file exists and get its metadata
    let metadata = tokio::fs::metadata(&file_path).await.map_err(|e| {
        format!("Failed to access file '{}': {}", file_path.display(), e)
    })?;

    if !metadata.is_file() {
        return Err(format!("'{}' is not a file", file_path.display()).into());
    }

    let file_size = metadata.len();

    // Parse MP4 to extract video track information
    println!("Parsing MP4 file...");
    let video_info = parse_mp4_video_track(&file_path)?;

    if let Some(ref info) = video_info {
        println!("Video track found:");
        println!("  Resolution: {}x{}", info.width, info.height);
        println!("  Timescale:  {}", info.timescale);
        println!("  Duration:   {:.2}s", info.duration as f64 / info.timescale as f64);
        println!("  Profile:    {}", info.profile_level_id);
        println!("  SPS size:   {} bytes", info.sps.len());
        println!("  PPS size:   {} bytes", info.pps.len());
    } else {
        return Err("No video track found in MP4 file".into());
    }

    println!("═══════════════════════════════════════════════════════════");
    println!("  RTSP Streaming Server");
    println!("═══════════════════════════════════════════════════════════");
    println!("  File:       {}", file_path.display());
    println!("  Size:       {} bytes ({:.2} MB)", file_size, file_size as f64 / 1_048_576.0);
    println!("  Protocol:   RTSP/RTP over UDP");
    println!("═══════════════════════════════════════════════════════════");

    let state = Arc::new(RtspServerState {
        file_path: file_path.canonicalize()?,
        file_size,
        video_info,
        sessions: Arc::new(Mutex::new(HashMap::new())),
        base_rtp_port: 5004,
    });

    let addr: SocketAddr = format!("{}:{}", host, port).parse()?;
    let listener = TcpListener::bind(addr).await?;

    println!("  Listening:  rtsp://{}", addr);
    println!("═══════════════════════════════════════════════════════════");
    println!();
    println!("Stream URL: rtsp://{}:{}/video.mp4",
        if host == "0.0.0.0" { "localhost" } else { &host },
        port
    );
    println!();

    loop {
        let (stream, remote_addr) = listener.accept().await?;
        let state = state.clone();

        tokio::spawn(async move {
            if let Err(e) = handle_rtsp_connection(stream, remote_addr, state).await {
                eprintln!("Error handling RTSP connection from {}: {}", remote_addr, e);
            }
        });
    }
}

/// Parse MP4 file to extract video track information
fn parse_mp4_video_track(path: &PathBuf) -> Result<Option<VideoTrackInfo>, BoxError> {
    let file = StdFile::open(path)?;
    let size = file.metadata()?.len();
    let reader = BufReader::new(file);

    let mp4 = mp4::Mp4Reader::read_header(reader, size)?;

    // Find video track
    for track_id in 1..=mp4.tracks().len() {
        let track = mp4.tracks().get(&(track_id as u32));
        if track.is_none() {
            continue;
        }
        let track = track.unwrap();

        if track.track_type()? == mp4::TrackType::Video {
            // Extract video parameters
            let width = track.width();
            let height = track.height();
            let timescale = track.timescale();
            let duration = track.duration();

            // Extract H.264 codec configuration (avcC)
            if let Some(avc1) = &track.trak.mdia.minf.stbl.stsd.avc1 {
                let avcc = &avc1.avcc;

                // Extract SPS and PPS
                let mut sps = Vec::new();
                let mut pps = Vec::new();

                if !avcc.sequence_parameter_sets.is_empty() {
                    sps = avcc.sequence_parameter_sets[0].bytes.clone();
                }

                if !avcc.picture_parameter_sets.is_empty() {
                    pps = avcc.picture_parameter_sets[0].bytes.clone();
                }

                // Create profile-level-id from AVC config
                let profile_level_id = format!(
                    "{:02X}{:02X}{:02X}",
                    avcc.avc_profile_indication,
                    avcc.profile_compatibility,
                    avcc.avc_level_indication
                );

                return Ok(Some(VideoTrackInfo {
                    track_id: track_id as u32,
                    timescale,
                    duration: duration.as_secs(),
                    width,
                    height,
                    sps,
                    pps,
                    profile_level_id,
                }));
            }
        }
    }

    Ok(None)
}

async fn handle_rtsp_connection(
    mut stream: TcpStream,
    remote_addr: SocketAddr,
    state: Arc<RtspServerState>,
) -> Result<(), BoxError> {
    let (reader, mut writer) = stream.split();
    let mut reader = TokioBufReader::new(reader);
    let mut buffer = String::new();

    println!("[{}] RTSP connection established", remote_addr);

    loop {
        buffer.clear();

        // Read request line
        let bytes_read = reader.read_line(&mut buffer).await?;
        if bytes_read == 0 {
            break; // Connection closed
        }

        // Parse RTSP request (simplified)
        let request_line = buffer.trim().to_string();
        if request_line.is_empty() {
            continue;
        }

        println!("[{}] {}", remote_addr, request_line);

        // Read headers
        let mut headers = Vec::new();
        loop {
            buffer.clear();
            reader.read_line(&mut buffer).await?;
            if buffer.trim().is_empty() {
                break;
            }
            headers.push(buffer.clone());
        }

        // Parse method from request line
        let parts: Vec<&str> = request_line.split_whitespace().collect();
        if parts.len() < 3 {
            continue;
        }

        let method = parts[0];
        let cseq = extract_header(&headers, "CSeq").unwrap_or("0");

        // Handle different RTSP methods
        let response = match method {
            "OPTIONS" => handle_options(cseq),
            "DESCRIBE" => handle_describe(cseq, &state).await?,
            "SETUP" => handle_setup(cseq, &headers, &state, remote_addr).await?,
            "PLAY" => handle_play(cseq, &headers, &state).await?,
            "TEARDOWN" => handle_teardown(cseq, &headers, &state).await?,
            _ => format!(
                "RTSP/1.0 405 Method Not Allowed\r\nCSeq: {}\r\n\r\n",
                cseq
            ),
        };

        writer.write_all(response.as_bytes()).await?;
        writer.flush().await?;

        // If PLAY command, start streaming
        if method == "PLAY" {
            let session_id = extract_header(&headers, "Session");
            if let Some(sid) = session_id {
                tokio::spawn(stream_rtp_h264(state.clone(), sid.to_string()));
            }
        }
    }

    println!("[{}] RTSP connection closed", remote_addr);
    Ok(())
}

fn handle_options(cseq: &str) -> String {
    format!(
        "RTSP/1.0 200 OK\r\n\
         CSeq: {}\r\n\
         Public: OPTIONS, DESCRIBE, SETUP, PLAY, TEARDOWN\r\n\
         \r\n",
        cseq
    )
}

async fn handle_describe(cseq: &str, state: &Arc<RtspServerState>) -> Result<String, BoxError> {
    let video_info = state.video_info.as_ref().ok_or("No video track")?;

    // Encode SPS and PPS as base64 for SDP
    let sps_base64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &video_info.sps);
    let pps_base64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &video_info.pps);

    // Create SDP with actual codec parameters
    let sdp = format!(
        "v=0\r\n\
         o=- 0 0 IN IP4 127.0.0.1\r\n\
         s=MP4 H.264 Stream\r\n\
         t=0 0\r\n\
         m=video 0 RTP/AVP 96\r\n\
         a=rtpmap:96 H264/90000\r\n\
         a=fmtp:96 packetization-mode=1;profile-level-id={};sprop-parameter-sets={},{}\r\n\
         a=control:track1\r\n",
        video_info.profile_level_id,
        sps_base64,
        pps_base64
    );

    let response = format!(
        "RTSP/1.0 200 OK\r\n\
         CSeq: {}\r\n\
         Content-Type: application/sdp\r\n\
         Content-Length: {}\r\n\
         \r\n\
         {}",
        cseq,
        sdp.len(),
        sdp
    );

    Ok(response)
}

async fn handle_setup(
    cseq: &str,
    headers: &[String],
    state: &Arc<RtspServerState>,
    client_addr: SocketAddr,
) -> Result<String, BoxError> {
    // Extract Transport header
    let transport = extract_header(headers, "Transport").unwrap_or("");

    // Parse client RTP/RTCP ports
    let (client_rtp_port, client_rtcp_port) = parse_client_ports(transport);

    // Allocate server RTP/RTCP ports
    let server_rtp_port = state.base_rtp_port;
    let server_rtcp_port = state.base_rtp_port + 1;

    // Create UDP socket for RTP
    let rtp_socket = UdpSocket::bind(format!("0.0.0.0:{}", server_rtp_port)).await?;
    rtp_socket.connect(format!("{}:{}", client_addr.ip(), client_rtp_port)).await?;

    println!("  → RTP: localhost:{} -> {}:{}", server_rtp_port, client_addr.ip(), client_rtp_port);

    // Generate session ID
    let session_id = format!("{:08x}", generate_random_u32());

    // Store session
    let session = RtspSession {
        session_id: session_id.clone(),
        client_rtp_port,
        client_rtcp_port,
        server_rtp_port,
        server_rtcp_port,
        rtp_socket: Arc::new(rtp_socket),
        is_playing: false,
    };

    state.sessions.lock().await.insert(session_id.clone(), session);

    let response = format!(
        "RTSP/1.0 200 OK\r\n\
         CSeq: {}\r\n\
         Session: {}\r\n\
         Transport: RTP/AVP;unicast;client_port={}-{};server_port={}-{}\r\n\
         \r\n",
        cseq,
        session_id,
        client_rtp_port,
        client_rtcp_port,
        server_rtp_port,
        server_rtcp_port
    );

    Ok(response)
}

async fn handle_play(
    cseq: &str,
    headers: &[String],
    state: &Arc<RtspServerState>,
) -> Result<String, BoxError> {
    let session_id = extract_header(headers, "Session").unwrap_or("");

    // Mark session as playing
    if let Some(session) = state.sessions.lock().await.get_mut(session_id) {
        session.is_playing = true;
        println!("  → Starting playback for session: {}", session_id);
    }

    let response = format!(
        "RTSP/1.0 200 OK\r\n\
         CSeq: {}\r\n\
         Session: {}\r\n\
         Range: npt=0.000-\r\n\
         RTP-Info: url=track1;seq=0;rtptime=0\r\n\
         \r\n",
        cseq, session_id
    );

    Ok(response)
}

async fn handle_teardown(
    cseq: &str,
    headers: &[String],
    state: &Arc<RtspServerState>,
) -> Result<String, BoxError> {
    let session_id = extract_header(headers, "Session").unwrap_or("");

    // Remove session
    state.sessions.lock().await.remove(session_id);
    println!("  → Session terminated: {}", session_id);

    let response = format!(
        "RTSP/1.0 200 OK\r\n\
         CSeq: {}\r\n\
         Session: {}\r\n\
         \r\n",
        cseq, session_id
    );

    Ok(response)
}

/// Stream H.264 video using proper RTP packetization
async fn stream_rtp_h264(state: Arc<RtspServerState>, session_id: String) {
    println!("  → RTP streaming started for session: {}", session_id);

    // Get session
    let rtp_socket = {
        let sessions = state.sessions.lock().await;
        if let Some(s) = sessions.get(&session_id) {
            s.rtp_socket.clone()
        } else {
            return;
        }
    };

    // Open MP4 file and read video samples
    let file = match StdFile::open(&state.file_path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("  ✗ Failed to open file: {}", e);
            return;
        }
    };

    let size = match file.metadata() {
        Ok(m) => m.len(),
        Err(e) => {
            eprintln!("  ✗ Failed to get file size: {}", e);
            return;
        }
    };

    let reader = BufReader::new(file);
    let mut mp4_reader = match mp4::Mp4Reader::read_header(reader, size) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("  ✗ Failed to parse MP4: {}", e);
            return;
        }
    };

    let video_info = state.video_info.as_ref().unwrap();
    let track_id = video_info.track_id;

    let mut sequence_number: u16 = 0;
    let mut timestamp: u32 = 0;
    let sample_count = mp4_reader.sample_count(track_id).unwrap_or(0);

    println!("  → Streaming {} video samples", sample_count);

    for sample_id in 1..=sample_count {
        // Check if session is still playing
        {
            let sessions = state.sessions.lock().await;
            if let Some(s) = sessions.get(&session_id) {
                if !s.is_playing {
                    break;
                }
            } else {
                break;
            }
        }

        // Read video sample
        let sample = match mp4_reader.read_sample(track_id, sample_id) {
            Ok(Some(s)) => s,
            Ok(None) => continue,
            Err(e) => {
                eprintln!("  ✗ Error reading sample {}: {}", sample_id, e);
                continue;
            }
        };

        // Send NAL units as RTP packets
        if let Err(e) = send_h264_sample_as_rtp(
            &rtp_socket,
            &sample.bytes,
            &mut sequence_number,
            timestamp,
        ).await {
            eprintln!("  ✗ Error sending RTP: {}", e);
            break;
        }

        // Update timestamp based on sample duration
        // Using 90kHz clock (standard for video RTP)
        let duration_90khz = (sample.duration as u64 * 90000 / video_info.timescale as u64) as u32;
        timestamp = timestamp.wrapping_add(duration_90khz);

        // Rate limiting based on sample duration
        let duration_ms = (sample.duration as u64 * 1000 / video_info.timescale as u64) as u64;
        tokio::time::sleep(tokio::time::Duration::from_millis(duration_ms)).await;
    }

    println!("  → RTP streaming ended for session: {}", session_id);
}

/// Send H.264 sample as RTP packets (RFC 6184 - Single NAL Unit mode)
async fn send_h264_sample_as_rtp(
    socket: &UdpSocket,
    sample_data: &[u8],
    sequence_number: &mut u16,
    timestamp: u32,
) -> Result<(), BoxError> {
    // Parse NAL units from sample data
    // MP4 format uses length-prefixed NAL units (not Annex B start codes)
    let mut offset = 0;

    while offset < sample_data.len() {
        if offset + 4 > sample_data.len() {
            break;
        }

        // Read NAL unit length (big-endian 4 bytes)
        let nal_length = u32::from_be_bytes([
            sample_data[offset],
            sample_data[offset + 1],
            sample_data[offset + 2],
            sample_data[offset + 3],
        ]) as usize;

        offset += 4;

        if offset + nal_length > sample_data.len() {
            break;
        }

        let nal_unit = &sample_data[offset..offset + nal_length];
        offset += nal_length;

        // Send NAL unit as RTP packet
        if nal_unit.len() <= 1400 {
            // Single NAL unit packet
            let rtp_packet = create_rtp_packet(*sequence_number, timestamp, nal_unit, true);
            socket.send(&rtp_packet).await?;
            *sequence_number = sequence_number.wrapping_add(1);
        } else {
            // Fragmentation Unit (FU-A) for large NAL units
            send_fragmented_nal(socket, nal_unit, sequence_number, timestamp).await?;
        }
    }

    Ok(())
}

/// Send large NAL unit using FU-A fragmentation (RFC 6184)
async fn send_fragmented_nal(
    socket: &UdpSocket,
    nal_unit: &[u8],
    sequence_number: &mut u16,
    timestamp: u32,
) -> Result<(), BoxError> {
    const MAX_PAYLOAD: usize = 1400;
    let nal_header = nal_unit[0];
    let nal_payload = &nal_unit[1..];

    let fu_indicator = (nal_header & 0xE0) | 28; // FU-A type = 28
    let nal_type = nal_header & 0x1F;

    let mut offset = 0;
    let mut is_first = true;

    while offset < nal_payload.len() {
        let chunk_size = std::cmp::min(MAX_PAYLOAD - 2, nal_payload.len() - offset);
        let is_last = offset + chunk_size >= nal_payload.len();

        // FU header
        let mut fu_header = nal_type;
        if is_first {
            fu_header |= 0x80; // Start bit
        }
        if is_last {
            fu_header |= 0x40; // End bit
        }

        // Create payload: FU indicator + FU header + data
        let mut payload = Vec::with_capacity(chunk_size + 2);
        payload.push(fu_indicator);
        payload.push(fu_header);
        payload.extend_from_slice(&nal_payload[offset..offset + chunk_size]);

        // Send RTP packet
        let marker = is_last;
        let rtp_packet = create_rtp_packet(*sequence_number, timestamp, &payload, marker);
        socket.send(&rtp_packet).await?;

        *sequence_number = sequence_number.wrapping_add(1);
        offset += chunk_size;
        is_first = false;
    }

    Ok(())
}

fn create_rtp_packet(sequence: u16, timestamp: u32, payload: &[u8], marker: bool) -> Vec<u8> {
    let mut packet = Vec::with_capacity(12 + payload.len());

    // RTP Header (12 bytes)
    let byte1 = 0x80; // V=2, P=0, X=0, CC=0
    let mut byte2 = 96;   // PT=96 (H.264 dynamic payload type)

    if marker {
        byte2 |= 0x80; // Set marker bit
    }

    packet.push(byte1);
    packet.push(byte2);
    packet.extend_from_slice(&sequence.to_be_bytes());
    packet.extend_from_slice(&timestamp.to_be_bytes());
    packet.extend_from_slice(&[0, 0, 0, 1]); // SSRC = 1

    // Payload
    packet.extend_from_slice(payload);

    packet
}

fn extract_header<'a>(headers: &'a [String], name: &str) -> Option<&'a str> {
    for header in headers {
        if let Some(pos) = header.find(':') {
            let (key, value) = header.split_at(pos);
            if key.trim().eq_ignore_ascii_case(name) {
                return Some(value[1..].trim());
            }
        }
    }
    None
}

fn parse_client_ports(transport: &str) -> (u16, u16) {
    // Parse "client_port=5000-5001" from Transport header
    if let Some(start) = transport.find("client_port=") {
        let ports_str = &transport[start + 12..];
        if let Some(end) = ports_str.find(';').or(Some(ports_str.len())) {
            let ports = &ports_str[..end];
            let parts: Vec<&str> = ports.split('-').collect();
            if parts.len() == 2 {
                if let (Ok(rtp), Ok(rtcp)) = (parts[0].parse(), parts[1].parse()) {
                    return (rtp, rtcp);
                }
            }
        }
    }
    (5000, 5001) // Default ports
}

fn generate_random_u32() -> u32 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos()
}
