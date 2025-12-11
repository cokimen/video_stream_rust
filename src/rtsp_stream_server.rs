use std::collections::HashMap;
use std::fs::File as StdFile;
use std::io::BufReader;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::Mutex;

use crate::chunk_processor::{ChunkProcessor, ChunkConfig};

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// RTSP Session state
struct RtspSession {
    session_id: String,
    video_setup: Option<TrackSetup>,
    audio_setup: Option<TrackSetup>,
    is_playing: bool,
    seek_time: f64,  // Seek position in seconds
}

/// Track setup information
struct TrackSetup {
    client_rtp_port: u16,
    client_rtcp_port: u16,
    server_rtp_port: u16,
    server_rtcp_port: u16,
    rtp_socket: Arc<UdpSocket>,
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

/// Audio track information extracted from MP4
#[derive(Clone)]
struct AudioTrackInfo {
    track_id: u32,
    timescale: u32,
    duration: u64,
    channels: u16,
    sample_rate: u32,
    audio_specific_config: Vec<u8>,  // AAC configuration
}

/// Server state
pub struct RtspServerState {
    file_path: PathBuf,
    file_size: u64,
    video_info: Option<VideoTrackInfo>,
    audio_info: Option<AudioTrackInfo>,
    sessions: Arc<Mutex<HashMap<String, RtspSession>>>,
    base_rtp_port: u16,
    chunk_processor: Arc<ChunkProcessor>,
}

pub async fn start_rtsp_server(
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

    // Parse MP4 to extract track information
    println!("Parsing MP4 file...");
    let (video_info, audio_info) = parse_mp4_tracks(&file_path)?;

    if let Some(ref info) = video_info {
        println!("Video track found:");
        println!("  Resolution: {}x{}", info.width, info.height);
        println!("  Timescale:  {}", info.timescale);
        println!("  Duration:   {:.2}s", info.duration as f64 / info.timescale as f64);
        println!("  Profile:    {}", info.profile_level_id);
    }

    if let Some(ref info) = audio_info {
        println!("Audio track found:");
        println!("  Channels:     {}", info.channels);
        println!("  Sample Rate:  {} Hz", info.sample_rate);
        println!("  Timescale:    {}", info.timescale);
        println!("  Duration:     {:.2}s", info.duration as f64 / info.timescale as f64);
    }

    if video_info.is_none() && audio_info.is_none() {
        return Err("No video or audio track found in MP4 file".into());
    }

    // Initialize chunk processor for efficient file reading
    let chunk_config = ChunkConfig {
        chunk_size: chunk_size * 1024, // Convert KB to bytes
        buffer_ahead: 3,
        max_cache_size: 10,
        cache_dir: Some(PathBuf::from("chunk_cache")), // Enable disk caching
    };
    let chunk_processor = ChunkProcessor::new(file_path.clone(), chunk_config).await?;

    // Pre-chunk the file to disk cache
    println!("═══════════════════════════════════════════════════════════");
    chunk_processor.prechunk_file().await?;
    println!("═══════════════════════════════════════════════════════════");

    let chunk_processor = Arc::new(chunk_processor);

    println!("═══════════════════════════════════════════════════════════");
    println!("  RTSP Streaming Server");
    println!("═══════════════════════════════════════════════════════════");
    println!("  File:       {}", file_path.display());
    println!("  Size:       {} bytes ({:.2} MB)", file_size, file_size as f64 / 1_048_576.0);
    println!("  Protocol:   RTSP/RTP over UDP");
    println!("  Chunk Size: {} KB", chunk_size);
    println!("═══════════════════════════════════════════════════════════");

    let state = Arc::new(RtspServerState {
        file_path: file_path.canonicalize()?,
        file_size,
        video_info,
        audio_info,
        sessions: Arc::new(Mutex::new(HashMap::new())),
        base_rtp_port: 5004,
        chunk_processor,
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

/// Parse MP4 file to extract video and audio track information
fn parse_mp4_tracks(path: &PathBuf) -> Result<(Option<VideoTrackInfo>, Option<AudioTrackInfo>), BoxError> {
    let file = StdFile::open(path)?;
    let size = file.metadata()?.len();
    let reader = BufReader::new(file);

    let mp4 = mp4::Mp4Reader::read_header(reader, size)?;

    let mut video_info = None;
    let mut audio_info = None;

    // Find video and audio tracks
    for track_id in 1..=mp4.tracks().len() {
        let track = match mp4.tracks().get(&(track_id as u32)) {
            Some(t) => t,
            None => continue,
        };

        match track.track_type()? {
            mp4::TrackType::Video => {
                let width = track.width();
                let height = track.height();
                let timescale = track.timescale();
                let duration = track.duration();

                // Extract H.264 codec configuration (avcC)
                if let Some(avc1) = &track.trak.mdia.minf.stbl.stsd.avc1 {
                    let avcc = &avc1.avcc;

                    let mut sps = Vec::new();
                    let mut pps = Vec::new();

                    if !avcc.sequence_parameter_sets.is_empty() {
                        sps = avcc.sequence_parameter_sets[0].bytes.clone();
                    }

                    if !avcc.picture_parameter_sets.is_empty() {
                        pps = avcc.picture_parameter_sets[0].bytes.clone();
                    }

                    let profile_level_id = format!(
                        "{:02X}{:02X}{:02X}",
                        avcc.avc_profile_indication,
                        avcc.profile_compatibility,
                        avcc.avc_level_indication
                    );

                    video_info = Some(VideoTrackInfo {
                        track_id: track_id as u32,
                        timescale,
                        duration: duration.as_secs(),
                        width,
                        height,
                        sps,
                        pps,
                        profile_level_id,
                    });
                }
            }
            mp4::TrackType::Audio => {
                let timescale = track.timescale();
                let duration = track.duration();

                // Extract AAC configuration
                if let Some(mp4a) = &track.trak.mdia.minf.stbl.stsd.mp4a {
                    let channels = mp4a.channelcount;
                    let sample_rate = mp4a.samplerate.value() as u32;

                    // Build AudioSpecificConfig from esds parameters
                    let mut audio_specific_config = Vec::new();
                    if let Some(esds) = &mp4a.esds {
                        // AudioSpecificConfig format:
                        // 5 bits: audioObjectType (profile + 1)
                        // 4 bits: samplingFrequencyIndex
                        // 4 bits: channelConfiguration
                        let audio_object_type = esds.es_desc.dec_config.dec_specific.profile + 1;
                        let freq_index = esds.es_desc.dec_config.dec_specific.freq_index;
                        let chan_conf = esds.es_desc.dec_config.dec_specific.chan_conf;

                        // Pack into 2 bytes
                        let byte1 = (audio_object_type << 3) | ((freq_index >> 1) & 0x07);
                        let byte2 = ((freq_index & 0x01) << 7) | (chan_conf << 3);

                        audio_specific_config = vec![byte1, byte2];
                    }

                    audio_info = Some(AudioTrackInfo {
                        track_id: track_id as u32,
                        timescale,
                        duration: duration.as_secs(),
                        channels,
                        sample_rate,
                        audio_specific_config,
                    });
                }
            }
            _ => {
                // Ignore subtitle and other track types
            }
        }
    }

    Ok((video_info, audio_info))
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
        let url = parts[1];
        let cseq = extract_header(&headers, "CSeq").unwrap_or("0");

        // Handle different RTSP methods
        let response = match method {
            "OPTIONS" => handle_options(cseq),
            "DESCRIBE" => handle_describe(cseq, &state).await?,
            "SETUP" => handle_setup(cseq, url, &headers, &state, remote_addr).await?,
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
                tokio::spawn(stream_media(state.clone(), sid.to_string()));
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
    let mut sdp = String::from(
        "v=0\r\n\
         o=- 0 0 IN IP4 127.0.0.1\r\n\
         s=MP4 Stream\r\n\
         t=0 0\r\n"
    );

    // Add video media description
    if let Some(ref video_info) = state.video_info {
        let sps_base64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &video_info.sps);
        let pps_base64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &video_info.pps);

        sdp.push_str(&format!(
            "m=video 0 RTP/AVP 96\r\n\
             a=rtpmap:96 H264/90000\r\n\
             a=fmtp:96 packetization-mode=1;profile-level-id={};sprop-parameter-sets={},{}\r\n\
             a=control:trackID=0\r\n",
            video_info.profile_level_id,
            sps_base64,
            pps_base64
        ));
    }

    // Add audio media description
    if let Some(ref audio_info) = state.audio_info {
        let config_base64 = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &audio_info.audio_specific_config);

        sdp.push_str(&format!(
            "m=audio 0 RTP/AVP 97\r\n\
             a=rtpmap:97 MPEG4-GENERIC/{}/{}\r\n\
             a=fmtp:97 streamtype=5;profile-level-id=1;mode=AAC-hbr;sizelength=13;indexlength=3;indexdeltalength=3;config={}\r\n\
             a=control:trackID=1\r\n",
            audio_info.sample_rate,
            audio_info.channels,
            config_base64
        ));
    }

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
    url: &str,
    headers: &[String],
    state: &Arc<RtspServerState>,
    client_addr: SocketAddr,
) -> Result<String, BoxError> {
    let transport = extract_header(headers, "Transport").unwrap_or("");
    let (client_rtp_port, client_rtcp_port) = parse_client_ports(transport);

    // Determine if this is video or audio track based on URL
    let is_video = url.contains("trackID=0");
    let is_audio = url.contains("trackID=1");

    // Get or create session
    let session_header = extract_header(headers, "Session");
    let session_id = session_header.unwrap_or(&format!("{:08x}", generate_random_u32())).to_string();

    let mut sessions = state.sessions.lock().await;
    let session = sessions.entry(session_id.clone()).or_insert_with(|| RtspSession {
        session_id: session_id.clone(),
        video_setup: None,
        audio_setup: None,
        is_playing: false,
        seek_time: 0.0,
    });

    // Allocate RTP ports (video: 5004-5005, audio: 5006-5007)
    let (server_rtp_port, server_rtcp_port) = if is_video {
        (state.base_rtp_port, state.base_rtp_port + 1)
    } else {
        (state.base_rtp_port + 2, state.base_rtp_port + 3)
    };

    // Create UDP socket
    let rtp_socket = UdpSocket::bind(format!("0.0.0.0:{}", server_rtp_port)).await?;
    rtp_socket.connect(format!("{}:{}", client_addr.ip(), client_rtp_port)).await?;

    let track_setup = TrackSetup {
        client_rtp_port,
        client_rtcp_port,
        server_rtp_port,
        server_rtcp_port,
        rtp_socket: Arc::new(rtp_socket),
    };

    if is_video {
        session.video_setup = Some(track_setup);
        println!("  → Video RTP: localhost:{} -> {}:{}", server_rtp_port, client_addr.ip(), client_rtp_port);
    } else if is_audio {
        session.audio_setup = Some(track_setup);
        println!("  → Audio RTP: localhost:{} -> {}:{}", server_rtp_port, client_addr.ip(), client_rtp_port);
    }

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

    // Parse Range header (e.g., "Range: npt=30.5-")
    let seek_time = if let Some(range_str) = extract_header(headers, "Range") {
        parse_range_time(range_str)
    } else {
        0.0
    };

    // Mark session as playing and set seek time
    if let Some(session) = state.sessions.lock().await.get_mut(session_id) {
        session.is_playing = true;
        session.seek_time = seek_time;
        println!("  → Starting playback for session: {} at {:.2}s", session_id, seek_time);
    }

    let response = format!(
        "RTSP/1.0 200 OK\r\n\
         CSeq: {}\r\n\
         Session: {}\r\n\
         Range: npt={:.3}-\r\n\
         RTP-Info: url=trackID=0;seq=0;rtptime=0,url=trackID=1;seq=0;rtptime=0\r\n\
         \r\n",
        cseq, session_id, seek_time
    );

    Ok(response)
}

async fn handle_teardown(
    cseq: &str,
    headers: &[String],
    state: &Arc<RtspServerState>,
) -> Result<String, BoxError> {
    let session_id = extract_header(headers, "Session").unwrap_or("");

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

/// Stream both video and audio
async fn stream_media(state: Arc<RtspServerState>, session_id: String) {
    println!("  → Media streaming started for session: {}", session_id);

    // Spawn separate tasks for video and audio
    let video_state = state.clone();
    let video_session_id = session_id.clone();
    let video_handle = tokio::spawn(async move {
        if video_state.video_info.is_some() {
            stream_video(video_state, video_session_id).await;
        }
    });

    let audio_state = state.clone();
    let audio_session_id = session_id.clone();
    let audio_handle = tokio::spawn(async move {
        if audio_state.audio_info.is_some() {
            stream_audio(audio_state, audio_session_id).await;
        }
    });

    // Wait for both to complete
    let _ = tokio::join!(video_handle, audio_handle);

    println!("  → Media streaming ended for session: {}", session_id);
}

async fn stream_video(state: Arc<RtspServerState>, session_id: String) {
    // Get video RTP socket and seek time
    let (rtp_socket, seek_time) = {
        let sessions = state.sessions.lock().await;
        match sessions.get(&session_id) {
            Some(s) => match &s.video_setup {
                Some(setup) => (setup.rtp_socket.clone(), s.seek_time),
                None => return,
            },
            None => return,
        }
    };

    // Open MP4 and stream video samples
    let file = match StdFile::open(&state.file_path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("  ✗ Failed to open file: {}", e);
            return;
        }
    };

    let size = file.metadata().unwrap().len();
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

    // Find starting sample based on seek_time
    let start_sample = find_sample_at_time(&mut mp4_reader, track_id, seek_time, video_info.timescale);
    if seek_time > 0.0 {
        println!("  → Seeking video to {:.2}s (sample {})", seek_time, start_sample);
    }

    // Preload chunks for the first batch of samples
    preload_chunks_for_samples(&state.chunk_processor, &mut mp4_reader, track_id, start_sample, 10).await;

    // Calculate timestamp offset for seek
    if let Ok(Some(sample)) = mp4_reader.read_sample(track_id, start_sample) {
        let elapsed_time = (sample.start_time as u64 * 90000 / video_info.timescale as u64) as u32;
        timestamp = elapsed_time;
    }

    for sample_id in start_sample..=sample_count {
        // Check if still playing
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

        // Preload chunks every 10 video samples for smoother streaming
        if (sample_id - start_sample) % 10 == 0 && sample_id < sample_count {
            let next_sample = sample_id + 1;
            let chunk_proc = state.chunk_processor.clone();
            tokio::spawn(async move {
                // Preload next 3 chunks asynchronously
                for i in 0..3 {
                    let chunk_idx = chunk_proc.chunk_index_for_offset(next_sample as u64 * 1024) + i;
                    if chunk_idx < chunk_proc.total_chunks() {
                        let _ = chunk_proc.load_chunk(chunk_idx).await;
                    }
                }
            });
        }

        let sample = match mp4_reader.read_sample(track_id, sample_id) {
            Ok(Some(s)) => s,
            Ok(None) => continue,
            Err(e) => {
                eprintln!("  ✗ Error reading video sample {}: {}", sample_id, e);
                continue;
            }
        };

        if let Err(e) = send_h264_sample_as_rtp(
            &rtp_socket,
            &sample.bytes,
            &mut sequence_number,
            timestamp,
        ).await {
            eprintln!("  ✗ Error sending video RTP: {}", e);
            break;
        }

        let duration_90khz = (sample.duration as u64 * 90000 / video_info.timescale as u64) as u32;
        timestamp = timestamp.wrapping_add(duration_90khz);

        let duration_ms = (sample.duration as u64 * 1000 / video_info.timescale as u64) as u64;
        tokio::time::sleep(tokio::time::Duration::from_millis(duration_ms)).await;
    }
}

async fn stream_audio(state: Arc<RtspServerState>, session_id: String) {
    // Get audio RTP socket and seek time
    let (rtp_socket, seek_time) = {
        let sessions = state.sessions.lock().await;
        match sessions.get(&session_id) {
            Some(s) => match &s.audio_setup {
                Some(setup) => (setup.rtp_socket.clone(), s.seek_time),
                None => return,
            },
            None => return,
        }
    };

    // Open MP4 and stream audio samples
    let file = match StdFile::open(&state.file_path) {
        Ok(f) => f,
        Err(e) => {
            eprintln!("  ✗ Failed to open file: {}", e);
            return;
        }
    };

    let size = file.metadata().unwrap().len();
    let reader = BufReader::new(file);
    let mut mp4_reader = match mp4::Mp4Reader::read_header(reader, size) {
        Ok(r) => r,
        Err(e) => {
            eprintln!("  ✗ Failed to parse MP4: {}", e);
            return;
        }
    };

    let audio_info = state.audio_info.as_ref().unwrap();
    let track_id = audio_info.track_id;

    let mut sequence_number: u16 = 0;
    let mut timestamp: u32 = 0;
    let sample_count = mp4_reader.sample_count(track_id).unwrap_or(0);

    // Find starting sample based on seek_time
    let start_sample = find_sample_at_time(&mut mp4_reader, track_id, seek_time, audio_info.timescale);
    if seek_time > 0.0 {
        println!("  → Seeking audio to {:.2}s (sample {})", seek_time, start_sample);
    }

    // Preload chunks for the first batch of audio samples
    preload_chunks_for_samples(&state.chunk_processor, &mut mp4_reader, track_id, start_sample, 10).await;

    // Calculate timestamp offset for seek
    if let Ok(Some(sample)) = mp4_reader.read_sample(track_id, start_sample) {
        let elapsed_time = (sample.start_time as u64 * audio_info.sample_rate as u64 / audio_info.timescale as u64) as u32;
        timestamp = elapsed_time;
    }

    for sample_id in start_sample..=sample_count {
        // Check if still playing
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

        let sample = match mp4_reader.read_sample(track_id, sample_id) {
            Ok(Some(s)) => s,
            Ok(None) => continue,
            Err(e) => {
                eprintln!("  ✗ Error reading audio sample {}: {}", sample_id, e);
                continue;
            }
        };

        if let Err(e) = send_aac_sample_as_rtp(
            &rtp_socket,
            &sample.bytes,
            sequence_number,
            timestamp,
        ).await {
            eprintln!("  ✗ Error sending audio RTP: {}", e);
            break;
        }

        sequence_number = sequence_number.wrapping_add(1);

        // AAC uses sample rate as timestamp clock
        let duration_ts = (sample.duration as u64 * audio_info.sample_rate as u64 / audio_info.timescale as u64) as u32;
        timestamp = timestamp.wrapping_add(duration_ts);

        let duration_ms = (sample.duration as u64 * 1000 / audio_info.timescale as u64) as u64;
        tokio::time::sleep(tokio::time::Duration::from_millis(duration_ms)).await;
    }
}

/// Send AAC audio sample as RTP packet (RFC 3640)
async fn send_aac_sample_as_rtp(
    socket: &UdpSocket,
    sample_data: &[u8],
    sequence: u16,
    timestamp: u32,
) -> Result<(), BoxError> {
    // AAC-hbr: AU-headers-length (16 bits) + AU-header (16 bits) + AAC frame
    let au_header_length: u16 = 16; // bits
    let au_size = sample_data.len() as u16;

    let mut payload = Vec::with_capacity(4 + sample_data.len());

    // AU-headers-length (16 bits, in bits)
    payload.extend_from_slice(&au_header_length.to_be_bytes());

    // AU-header: AU-size (13 bits) + AU-Index (3 bits)
    let au_header = (au_size << 3) | 0; // AU-Index = 0
    payload.extend_from_slice(&au_header.to_be_bytes());

    // AAC frame data
    payload.extend_from_slice(sample_data);

    let rtp_packet = create_rtp_packet(sequence, timestamp, &payload, true, 97);
    socket.send(&rtp_packet).await?;

    Ok(())
}

async fn send_h264_sample_as_rtp(
    socket: &UdpSocket,
    sample_data: &[u8],
    sequence_number: &mut u16,
    timestamp: u32,
) -> Result<(), BoxError> {
    let mut offset = 0;

    while offset < sample_data.len() {
        if offset + 4 > sample_data.len() {
            break;
        }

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

        if nal_unit.len() <= 1400 {
            let rtp_packet = create_rtp_packet(*sequence_number, timestamp, nal_unit, true, 96);
            socket.send(&rtp_packet).await?;
            *sequence_number = sequence_number.wrapping_add(1);
        } else {
            send_fragmented_nal(socket, nal_unit, sequence_number, timestamp).await?;
        }
    }

    Ok(())
}

async fn send_fragmented_nal(
    socket: &UdpSocket,
    nal_unit: &[u8],
    sequence_number: &mut u16,
    timestamp: u32,
) -> Result<(), BoxError> {
    const MAX_PAYLOAD: usize = 1400;
    let nal_header = nal_unit[0];
    let nal_payload = &nal_unit[1..];

    let fu_indicator = (nal_header & 0xE0) | 28;
    let nal_type = nal_header & 0x1F;

    let mut offset = 0;
    let mut is_first = true;

    while offset < nal_payload.len() {
        let chunk_size = std::cmp::min(MAX_PAYLOAD - 2, nal_payload.len() - offset);
        let is_last = offset + chunk_size >= nal_payload.len();

        let mut fu_header = nal_type;
        if is_first {
            fu_header |= 0x80;
        }
        if is_last {
            fu_header |= 0x40;
        }

        let mut payload = Vec::with_capacity(chunk_size + 2);
        payload.push(fu_indicator);
        payload.push(fu_header);
        payload.extend_from_slice(&nal_payload[offset..offset + chunk_size]);

        let marker = is_last;
        let rtp_packet = create_rtp_packet(*sequence_number, timestamp, &payload, marker, 96);
        socket.send(&rtp_packet).await?;

        *sequence_number = sequence_number.wrapping_add(1);
        offset += chunk_size;
        is_first = false;
    }

    Ok(())
}

fn create_rtp_packet(sequence: u16, timestamp: u32, payload: &[u8], marker: bool, payload_type: u8) -> Vec<u8> {
    let mut packet = Vec::with_capacity(12 + payload.len());

    let byte1 = 0x80; // V=2, P=0, X=0, CC=0
    let mut byte2 = payload_type;

    if marker {
        byte2 |= 0x80;
    }

    packet.push(byte1);
    packet.push(byte2);
    packet.extend_from_slice(&sequence.to_be_bytes());
    packet.extend_from_slice(&timestamp.to_be_bytes());
    packet.extend_from_slice(&[0, 0, 0, 1]); // SSRC = 1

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
    (5000, 5001)
}

fn generate_random_u32() -> u32 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos()
}

/// Parse RTSP Range header (e.g., "npt=30.5-" or "npt=0.000-")
fn parse_range_time(range_str: &str) -> f64 {
    // Format: "npt=30.5-" or "npt=0.000-40.0"
    if let Some(npt_part) = range_str.strip_prefix("npt=") {
        // Extract start time
        if let Some(dash_pos) = npt_part.find('-') {
            let start_str = &npt_part[..dash_pos];
            return start_str.parse().unwrap_or(0.0);
        }
    }
    0.0
}

/// Preload chunks for a range of samples to optimize streaming
async fn preload_chunks_for_samples(
    chunk_processor: &Arc<ChunkProcessor>,
    _mp4_reader: &mut mp4::Mp4Reader<BufReader<StdFile>>,
    _track_id: u32,
    _start_sample: u32,
    count: u32,
) {
    // Preload next chunks based on file size and current position
    // This is a simplified approach - we preload chunks sequentially
    let total_chunks = chunk_processor.total_chunks();
    let chunks_to_preload = (count as usize).min(5);

    for i in 0..chunks_to_preload {
        if i < total_chunks {
            let processor = chunk_processor.clone();
            tokio::spawn(async move {
                let _ = processor.load_chunk(i).await;
            });
        }
    }
}

/// Find the sample closest to the given time (in seconds)
fn find_sample_at_time(mp4_reader: &mut mp4::Mp4Reader<BufReader<StdFile>>, track_id: u32, seek_time: f64, timescale: u32) -> u32 {
    if seek_time <= 0.0 {
        return 1; // Start from beginning
    }

    let sample_count = mp4_reader.sample_count(track_id).unwrap_or(0);

    // Binary search for the sample at the requested time
    let target_timestamp = (seek_time * timescale as f64) as u64;

    // Linear search (could be optimized with binary search)
    for sample_id in 1..=sample_count {
        if let Ok(Some(sample)) = mp4_reader.read_sample(track_id, sample_id) {
            let sample_time = sample.start_time;
            if sample_time >= target_timestamp {
                // For video, try to find previous keyframe
                return find_previous_keyframe(mp4_reader, track_id, sample_id);
            }
        }
    }

    1 // Default to first sample if not found
}

/// Find the nearest keyframe before or at the given sample
fn find_previous_keyframe(mp4_reader: &mut mp4::Mp4Reader<BufReader<StdFile>>, track_id: u32, sample_id: u32) -> u32 {
    // Search backwards for a keyframe
    for id in (1..=sample_id).rev() {
        if let Ok(Some(sample)) = mp4_reader.read_sample(track_id, id) {
            if sample.is_sync {
                return id;
            }
        }
    }
    1 // Default to first sample
}
