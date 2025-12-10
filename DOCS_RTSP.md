# RTSP Protocol Documentation

## Table of Contents
1. [Overview](#overview)
2. [RTSP Protocol Format](#rtsp-protocol-format)
3. [RTSP Methods](#rtsp-methods)
4. [Session Description Protocol (SDP)](#session-description-protocol-sdp)
5. [RTP Packet Format](#rtp-packet-format)
6. [Implementation Examples](#implementation-examples)
7. [Troubleshooting](#troubleshooting)

---

## Overview

**RTSP (Real-Time Streaming Protocol)** is an application-level protocol for control over the delivery of data with real-time properties. It provides VCR-style control (play, pause, seek) for multimedia streams.

### Protocol Stack
```
┌─────────────────────────┐
│   Client (VLC, etc.)    │
├─────────────────────────┤
│   RTSP (TCP Port 554)   │  ← Control channel
├─────────────────────────┤
│   RTP (UDP)             │  ← Media data
├─────────────────────────┤
│   RTCP (UDP)            │  ← Control feedback
├─────────────────────────┤
│   IP/Network            │
└─────────────────────────┘
```

### Key Concepts
- **RTSP**: Controls the streaming (TCP, port 554 by default)
- **RTP**: Transports the actual media data (UDP)
- **RTCP**: Provides feedback on quality (UDP)
- **SDP**: Describes the media session

---

## RTSP Protocol Format

### Request Format
```
METHOD rtsp://server:port/path RTSP/1.0
Header1: value1
Header2: value2

[Optional Body]
```

### Response Format
```
RTSP/1.0 STATUS_CODE Status Message
Header1: value1
Header2: value2

[Optional Body]
```

### Common Headers

| Header | Description | Example |
|--------|-------------|---------|
| `CSeq` | Sequence number (required) | `CSeq: 1` |
| `Session` | Session identifier | `Session: 12345678` |
| `Transport` | Transport parameters | `Transport: RTP/AVP;unicast;client_port=5000-5001` |
| `Range` | Time range for playback | `Range: npt=30.5-` |
| `Content-Type` | Body content type | `Content-Type: application/sdp` |
| `Content-Length` | Body length in bytes | `Content-Length: 435` |

### Status Codes

| Code | Message | Description |
|------|---------|-------------|
| 200 | OK | Request successful |
| 400 | Bad Request | Malformed request |
| 404 | Not Found | Resource not found |
| 405 | Method Not Allowed | Method not supported |
| 454 | Session Not Found | Invalid session ID |
| 500 | Internal Server Error | Server error |

---

## RTSP Methods

### 1. OPTIONS

**Purpose**: Query server capabilities

**Request:**
```
OPTIONS rtsp://localhost:8554/video.mp4 RTSP/1.0
CSeq: 1

```

**Response:**
```
RTSP/1.0 200 OK
CSeq: 1
Public: OPTIONS, DESCRIBE, SETUP, PLAY, TEARDOWN

```

---

### 2. DESCRIBE

**Purpose**: Retrieve media description (SDP)

**Request:**
```
DESCRIBE rtsp://localhost:8554/video.mp4 RTSP/1.0
CSeq: 2

```

**Response:**
```
RTSP/1.0 200 OK
CSeq: 2
Content-Type: application/sdp
Content-Length: 435

v=0
o=- 0 0 IN IP4 127.0.0.1
s=MP4 Stream
t=0 0
m=video 0 RTP/AVP 96
a=rtpmap:96 H264/90000
a=fmtp:96 packetization-mode=1;profile-level-id=4D401F;sprop-parameter-sets=Z01AH+ygKA...
a=control:trackID=0
m=audio 0 RTP/AVP 97
a=rtpmap:97 MPEG4-GENERIC/48000/2
a=fmtp:97 streamtype=5;profile-level-id=1;mode=AAC-hbr;config=GZA=
a=control:trackID=1
```

---

### 3. SETUP

**Purpose**: Establish transport parameters for media stream

**Request (Video Track):**
```
SETUP rtsp://localhost:8554/video.mp4/trackID=0 RTSP/1.0
CSeq: 3
Transport: RTP/AVP;unicast;client_port=5000-5001

```

**Response:**
```
RTSP/1.0 200 OK
CSeq: 3
Session: 12345678
Transport: RTP/AVP;unicast;client_port=5000-5001;server_port=5004-5005

```

**Request (Audio Track):**
```
SETUP rtsp://localhost:8554/video.mp4/trackID=1 RTSP/1.0
CSeq: 4
Session: 12345678
Transport: RTP/AVP;unicast;client_port=5002-5003

```

**Response:**
```
RTSP/1.0 200 OK
CSeq: 4
Session: 12345678
Transport: RTP/AVP;unicast;client_port=5002-5003;server_port=5006-5007

```

---

### 4. PLAY

**Purpose**: Start media playback

**Request (from beginning):**
```
PLAY rtsp://localhost:8554/video.mp4 RTSP/1.0
CSeq: 5
Session: 12345678

```

**Request (seek to 30.5 seconds):**
```
PLAY rtsp://localhost:8554/video.mp4 RTSP/1.0
CSeq: 5
Session: 12345678
Range: npt=30.5-

```

**Response:**
```
RTSP/1.0 200 OK
CSeq: 5
Session: 12345678
Range: npt=30.500-
RTP-Info: url=trackID=0;seq=0;rtptime=0,url=trackID=1;seq=0;rtptime=0

```

---

### 5. PAUSE

**Purpose**: Pause media playback

**Request:**
```
PAUSE rtsp://localhost:8554/video.mp4 RTSP/1.0
CSeq: 6
Session: 12345678

```

**Response:**
```
RTSP/1.0 200 OK
CSeq: 6
Session: 12345678

```

---

### 6. TEARDOWN

**Purpose**: Terminate session and free resources

**Request:**
```
TEARDOWN rtsp://localhost:8554/video.mp4 RTSP/1.0
CSeq: 7
Session: 12345678

```

**Response:**
```
RTSP/1.0 200 OK
CSeq: 7
Session: 12345678

```

---

## Session Description Protocol (SDP)

### SDP Structure

```
v=0                              # Protocol version
o=- 0 0 IN IP4 127.0.0.1        # Origin
s=MP4 Stream                     # Session name
t=0 0                            # Timing (0 0 = unbounded)
m=video 0 RTP/AVP 96            # Media description
a=rtpmap:96 H264/90000          # RTP mapping
a=fmtp:96 <params>              # Format parameters
a=control:trackID=0             # Control URL
```

### Video Track (H.264)

```
m=video 0 RTP/AVP 96
a=rtpmap:96 H264/90000
a=fmtp:96 packetization-mode=1;profile-level-id=4D401F;sprop-parameter-sets=<SPS>,<PPS>
a=control:trackID=0
```

**Parameters:**
- `profile-level-id`: H.264 profile and level (hex)
  - `4D401F` = Main Profile, Level 3.1
  - `42E01F` = Baseline Profile, Level 3.1
  - `64001F` = High Profile, Level 3.1
- `sprop-parameter-sets`: Base64-encoded SPS and PPS NAL units
- `packetization-mode=1`: FU-A fragmentation mode

### Audio Track (AAC)

```
m=audio 0 RTP/AVP 97
a=rtpmap:97 MPEG4-GENERIC/48000/2
a=fmtp:97 streamtype=5;profile-level-id=1;mode=AAC-hbr;sizelength=13;indexlength=3;indexdeltalength=3;config=<ASC>
a=control:trackID=1
```

**Parameters:**
- `48000/2`: Sample rate / channels
- `streamtype=5`: Audio stream
- `mode=AAC-hbr`: High bit-rate AAC
- `config`: Base64-encoded AudioSpecificConfig
- `sizelength=13`: AU-size field length (bits)

---

## RTP Packet Format

### RTP Header (12 bytes)

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|V=2|P|X|  CC   |M|     PT      |       Sequence Number         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                           Timestamp                           |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|           Synchronization Source (SSRC) Identifier            |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

**Fields:**
- `V` (2 bits): Version (always 2)
- `P` (1 bit): Padding flag
- `X` (1 bit): Extension flag
- `CC` (4 bits): CSRC count
- `M` (1 bit): Marker bit (1 = last fragment)
- `PT` (7 bits): Payload type
  - 96 = H.264 video (dynamic)
  - 97 = AAC audio (dynamic)
- `Sequence Number` (16 bits): Increments for each packet
- `Timestamp` (32 bits): Media sampling timestamp
  - Video: 90kHz clock
  - Audio: Sample rate (e.g., 48000 Hz)
- `SSRC` (32 bits): Synchronization source ID

---

### H.264 RTP Packetization (RFC 6184)

#### Single NAL Unit Mode (≤1400 bytes)

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    RTP Header (12 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|F|NRI|  Type   |                                               |
+-+-+-+-+-+-+-+-+          NAL Unit Data                        |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

#### Fragmentation Unit (FU-A) Mode (>1400 bytes)

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    RTP Header (12 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|F|NRI|  Type=28|S|E|R|  Type   |                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+        Fragment Data          |
|                                                               |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

**FU Header:**
- `S` (1 bit): Start bit (1 = first fragment)
- `E` (1 bit): End bit (1 = last fragment)
- `R` (1 bit): Reserved (0)
- `Type` (5 bits): Original NAL type

**NAL Unit Types:**
- 1: Non-IDR coded slice
- 5: IDR coded slice (keyframe)
- 7: SPS (Sequence Parameter Set)
- 8: PPS (Picture Parameter Set)
- 28: FU-A (Fragmentation Unit)

---

### AAC RTP Packetization (RFC 3640)

#### AAC-hbr Mode

```
 0                   1                   2                   3
 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                    RTP Header (12 bytes)                      |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|     AU-headers-length (16)    |   AU-size (13)  |AU-Index (3)|
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
|                        AAC Frame Data                         |
+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
```

**Fields:**
- `AU-headers-length`: Length of AU-headers in bits (always 16)
- `AU-size`: Size of AAC frame (13 bits)
- `AU-Index`: Index (3 bits, usually 0)

---

## Implementation Examples

### Typical RTSP Session Flow

```
Client                                    Server
  |                                         |
  |  1. OPTIONS                             |
  |  -------------------------------------> |
  |     <----------------------------------- |
  |                                         |
  |  2. DESCRIBE                            |
  |  -------------------------------------> |
  |     <----------------------------------- |
  |     (receives SDP)                      |
  |                                         |
  |  3. SETUP (video track)                 |
  |  -------------------------------------> |
  |     <----------------------------------- |
  |     (session ID, RTP ports)             |
  |                                         |
  |  4. SETUP (audio track)                 |
  |  -------------------------------------> |
  |     <----------------------------------- |
  |                                         |
  |  5. PLAY                                |
  |  -------------------------------------> |
  |     <----------------------------------- |
  |                                         |
  |     ====== RTP DATA (UDP) =========>    |
  |     ====== RTP DATA (UDP) =========>    |
  |     ====== RTP DATA (UDP) =========>    |
  |                                         |
  |  6. PLAY (Range: npt=30.5-)            |
  |  -------------------------------------> |
  |     <----------------------------------- |
  |                                         |
  |     ====== RTP DATA (UDP) =========>    |
  |     (from 30.5 seconds)                 |
  |                                         |
  |  7. TEARDOWN                            |
  |  -------------------------------------> |
  |     <----------------------------------- |
  |                                         |
```

---

### Range Header Formats

```
# Seek to 30.5 seconds
Range: npt=30.5-

# Play from start
Range: npt=0.000-

# Play a specific range
Range: npt=10.5-45.2

# Play last 60 seconds
Range: npt=-60

# SMPTE timecode (optional)
Range: smpte=10:07:33-

# Absolute time (optional)
Range: clock=20251210T153000Z-
```

**NPT (Normal Play Time):**
- Format: `npt=<start>-<end>`
- Start: seconds (float)
- End: seconds (float) or omitted for "to end"

---

### Transport Header Examples

```
# Unicast UDP (typical)
Transport: RTP/AVP;unicast;client_port=5000-5001

# Multicast
Transport: RTP/AVP;multicast;destination=224.0.0.1;port=5000-5001

# Interleaved mode (RTP over TCP)
Transport: RTP/AVP/TCP;interleaved=0-1

# With server ports in response
Transport: RTP/AVP;unicast;client_port=5000-5001;server_port=5004-5005
```

---

## Troubleshooting

### Common Issues

#### 1. No Audio/Video

**Check:**
- Both SETUP requests sent (video and audio tracks)
- Correct payload types (96 for video, 97 for audio)
- Client firewall allows UDP ports

**Debug:**
```bash
# Verify SDP has both tracks
echo -e "DESCRIBE rtsp://localhost:8554/video.mp4 RTSP/1.0\r\nCSeq: 1\r\n\r\n" | nc localhost 8554
```

#### 2. Seeking Not Working

**Check:**
- Range header format: `Range: npt=30.5-`
- Server implements Range parsing in PLAY
- Seeking to keyframes for video

**Debug:**
```bash
# Test seek request
echo -e "PLAY rtsp://localhost:8554/video.mp4 RTSP/1.0\r\nCSeq: 5\r\nSession: 12345678\r\nRange: npt=30.0-\r\n\r\n" | nc localhost 8554
```

#### 3. Choppy Playback

**Causes:**
- Starting from non-keyframe
- Network packet loss
- Incorrect RTP timestamps

**Solution:**
- Always seek to nearest previous I-frame
- Use proper timestamp calculation
- Check network quality

#### 4. Out of Sync Audio/Video

**Check:**
- Both tracks using correct timestamp base
  - Video: 90kHz
  - Audio: sample_rate (e.g., 48000 Hz)
- Timestamps start from correct seek position
- Sample durations calculated correctly

---

### Testing with VLC

```bash
# Open stream
vlc rtsp://localhost:8554/video.mp4

# With debug logging
vlc -vv --rtsp-tcp rtsp://localhost:8554/video.mp4

# Force TCP transport (for firewall issues)
vlc --rtsp-tcp rtsp://localhost:8554/video.mp4
```

---

### Testing with FFmpeg

```bash
# Play RTSP stream
ffplay rtsp://localhost:8554/video.mp4

# Save stream to file
ffmpeg -rtsp_transport tcp -i rtsp://localhost:8554/video.mp4 -c copy output.mp4

# Analyze stream
ffprobe -rtsp_transport tcp rtsp://localhost:8554/video.mp4
```

---

## References

- **RFC 2326**: RTSP - Real-Time Streaming Protocol
- **RFC 3550**: RTP - Real-time Transport Protocol
- **RFC 6184**: RTP Payload Format for H.264 Video
- **RFC 3640**: RTP Payload Format for MPEG-4 Audio (AAC)
- **RFC 4566**: SDP - Session Description Protocol

---

## Implementation Notes

### Our Server Implementation

**Supported Methods:**
- ✅ OPTIONS
- ✅ DESCRIBE
- ✅ SETUP (both video and audio)
- ✅ PLAY (with Range support)
- ✅ TEARDOWN
- ❌ PAUSE (not implemented)
- ❌ GET_PARAMETER (not implemented)
- ❌ SET_PARAMETER (not implemented)

**Features:**
- ✅ H.264 video streaming with proper RTP packetization
- ✅ AAC audio streaming with AAC-hbr mode
- ✅ Seeking with keyframe alignment
- ✅ Dual-track (audio + video) support
- ✅ SDP generation from MP4 metadata
- ✅ Proper timestamp synchronization

**Limitations:**
- UDP transport only (no TCP interleaving)
- No RTCP feedback
- No authentication
- No multicast support

---

**Created for:** MP4 Streaming Server
**Date:** December 2025
**Version:** 1.0
