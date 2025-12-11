use bytes::Bytes;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::{mpsc, RwLock};
use std::collections::HashMap;

type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Configuration for chunk processing
#[derive(Clone, Debug)]
pub struct ChunkConfig {
    /// Size of each chunk in bytes
    pub chunk_size: usize,
    /// Number of chunks to buffer ahead
    pub buffer_ahead: usize,
    /// Maximum number of chunks to keep in cache
    pub max_cache_size: usize,
    /// Directory to store cached chunks on disk (None = memory only)
    pub cache_dir: Option<PathBuf>,
}

impl Default for ChunkConfig {
    fn default() -> Self {
        Self {
            chunk_size: 256 * 1024, // 256 KB default
            buffer_ahead: 3,         // Buffer 3 chunks ahead
            max_cache_size: 10,      // Keep max 10 chunks in cache
            cache_dir: Some(PathBuf::from("chunk_cache")), // Default cache directory
        }
    }
}

/// Represents a chunk of MP4 data
#[derive(Clone, Debug)]
pub struct MediaChunk {
    /// Chunk index (sequential)
    pub index: usize,
    /// Byte offset in the file
    pub offset: u64,
    /// Chunk data
    pub data: Bytes,
    /// Actual size (may be less than chunk_size for last chunk)
    pub size: usize,
    /// Timestamp range covered by this chunk (in seconds)
    pub time_range: Option<(f64, f64)>,
}

/// Chunk processor for RTSP streaming
pub struct ChunkProcessor {
    file_path: PathBuf,
    file_size: u64,
    config: ChunkConfig,
    chunk_cache: Arc<RwLock<HashMap<usize, MediaChunk>>>,
    total_chunks: usize,
}

impl ChunkProcessor {
    /// Create a new chunk processor
    pub async fn new(
        file_path: PathBuf,
        config: ChunkConfig,
    ) -> Result<Self, BoxError> {
        let metadata = tokio::fs::metadata(&file_path).await?;
        let file_size = metadata.len();
        let total_chunks = ((file_size as f64) / (config.chunk_size as f64)).ceil() as usize;

        Ok(Self {
            file_path,
            file_size,
            config,
            chunk_cache: Arc::new(RwLock::new(HashMap::new())),
            total_chunks,
        })
    }

    /// Get the total number of chunks
    pub fn total_chunks(&self) -> usize {
        self.total_chunks
    }

    /// Get file size
    pub fn file_size(&self) -> u64 {
        self.file_size
    }

    /// Calculate chunk index for a given byte offset
    pub fn chunk_index_for_offset(&self, offset: u64) -> usize {
        (offset / self.config.chunk_size as u64) as usize
    }

    /// Calculate byte offset for a chunk index
    pub fn offset_for_chunk(&self, index: usize) -> u64 {
        (index * self.config.chunk_size) as u64
    }

    /// Load a specific chunk from disk
    pub async fn load_chunk(&self, index: usize) -> Result<MediaChunk, BoxError> {
        if index >= self.total_chunks {
            return Err(format!("Chunk index {} out of range (total: {})", index, self.total_chunks).into());
        }

        // Check memory cache first
        {
            let cache = self.chunk_cache.read().await;
            if let Some(chunk) = cache.get(&index) {
                return Ok(chunk.clone());
            }
        }

        let offset = self.offset_for_chunk(index);
        let chunk_size = if index == self.total_chunks - 1 {
            // Last chunk might be smaller
            (self.file_size - offset) as usize
        } else {
            self.config.chunk_size
        };

        // Try to load from disk cache if enabled
        let data = if let Some(ref cache_dir) = self.config.cache_dir {
            match self.load_chunk_from_disk_cache(cache_dir, index).await {
                Ok(cached_data) => {
                    // Loaded from cache
                    cached_data
                }
                Err(_) => {
                    // Not in disk cache, read from source file
                    let file_data = self.read_file_range(offset, chunk_size).await?;
                    // Save to disk cache for future use
                    if let Err(e) = self.save_chunk_to_disk_cache(cache_dir, index, &file_data).await {
                        eprintln!("  ✗ Failed to save chunk {} to disk cache: {}", index, e);
                    }
                    file_data
                }
            }
        } else {
            // No disk caching, just read from source
            self.read_file_range(offset, chunk_size).await?
        };

        let chunk = MediaChunk {
            index,
            offset,
            data: Bytes::from(data),
            size: chunk_size,
            time_range: None, // Can be calculated based on MP4 samples
        };

        // Cache the chunk in memory
        {
            let mut cache = self.chunk_cache.write().await;

            // Evict old chunks if cache is full
            if cache.len() >= self.config.max_cache_size {
                if let Some(oldest_key) = cache.keys().min().copied() {
                    cache.remove(&oldest_key);
                }
            }

            cache.insert(index, chunk.clone());
        }

        Ok(chunk)
    }

    /// Load a chunk from disk cache
    async fn load_chunk_from_disk_cache(&self, cache_dir: &PathBuf, index: usize) -> Result<Vec<u8>, BoxError> {
        let cache_file = self.get_chunk_cache_path(cache_dir, index);
        let data = tokio::fs::read(&cache_file).await?;
        Ok(data)
    }

    /// Save a chunk to disk cache
    async fn save_chunk_to_disk_cache(&self, cache_dir: &PathBuf, index: usize, data: &[u8]) -> Result<(), BoxError> {
        // Ensure cache directory exists
        tokio::fs::create_dir_all(cache_dir).await?;

        let cache_file = self.get_chunk_cache_path(cache_dir, index);
        tokio::fs::write(&cache_file, data).await?;
        Ok(())
    }

    /// Get the cache file path for a chunk
    fn get_chunk_cache_path(&self, cache_dir: &PathBuf, index: usize) -> PathBuf {
        // Create a unique filename based on source file and chunk index
        let file_name = self.file_path.file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("unknown");

        cache_dir.join(format!("{}_{:08}.chunk", file_name, index))
    }

    /// Read a range from the file
    async fn read_file_range(&self, offset: u64, size: usize) -> Result<Vec<u8>, BoxError> {
        use tokio::io::{AsyncReadExt, AsyncSeekExt};

        let mut file = tokio::fs::File::open(&self.file_path).await?;
        file.seek(std::io::SeekFrom::Start(offset)).await?;

        let mut buffer = vec![0u8; size];
        file.read_exact(&mut buffer).await?;

        Ok(buffer)
    }

    /// Stream chunks starting from a given index
    pub async fn stream_chunks(
        &self,
        start_index: usize,
        tx: mpsc::Sender<Result<MediaChunk, BoxError>>,
    ) -> Result<(), BoxError> {
        for index in start_index..self.total_chunks {
            // Load current chunk
            let chunk = match self.load_chunk(index).await {
                Ok(c) => c,
                Err(e) => {
                    let _ = tx.send(Err(e)).await;
                    break;
                }
            };

            // Send chunk
            if tx.send(Ok(chunk)).await.is_err() {
                // Receiver dropped, stop streaming
                break;
            }

            // Pre-load next chunks in background
            for ahead in 1..=self.config.buffer_ahead {
                let next_index = index + ahead;
                if next_index < self.total_chunks {
                    let processor = self.clone_ref();
                    tokio::spawn(async move {
                        let _ = processor.load_chunk(next_index).await;
                    });
                }
            }
        }

        Ok(())
    }

    /// Stream chunks for a specific byte range
    pub async fn stream_range(
        &self,
        start_offset: u64,
        end_offset: u64,
        tx: mpsc::Sender<Result<Bytes, BoxError>>,
    ) -> Result<(), BoxError> {
        let start_chunk = self.chunk_index_for_offset(start_offset);
        let end_chunk = self.chunk_index_for_offset(end_offset);

        for chunk_index in start_chunk..=end_chunk.min(self.total_chunks - 1) {
            let chunk = match self.load_chunk(chunk_index).await {
                Ok(c) => c,
                Err(e) => {
                    let _ = tx.send(Err(e)).await;
                    break;
                }
            };

            // Calculate the portion of this chunk to send
            let chunk_start = chunk.offset;
            let _chunk_end = chunk.offset + chunk.size as u64 - 1;

            let send_start = if chunk_index == start_chunk {
                (start_offset - chunk_start) as usize
            } else {
                0
            };

            let send_end = if chunk_index == end_chunk {
                (end_offset - chunk_start + 1) as usize
            } else {
                chunk.size
            };

            let slice = chunk.data.slice(send_start..send_end);

            if tx.send(Ok(slice)).await.is_err() {
                // Receiver dropped
                break;
            }
        }

        Ok(())
    }

    /// Get a reference clone for async operations
    fn clone_ref(&self) -> Arc<Self> {
        Arc::new(Self {
            file_path: self.file_path.clone(),
            file_size: self.file_size,
            config: self.config.clone(),
            chunk_cache: self.chunk_cache.clone(),
            total_chunks: self.total_chunks,
        })
    }

    /// Clear the chunk cache
    pub async fn clear_cache(&self) {
        let mut cache = self.chunk_cache.write().await;
        cache.clear();
    }

    /// Get current cache size
    pub async fn cache_size(&self) -> usize {
        let cache = self.chunk_cache.read().await;
        cache.len()
    }

    /// Preload chunks in a range
    pub async fn preload_range(&self, start_index: usize, count: usize) -> Result<(), BoxError> {
        let end_index = (start_index + count).min(self.total_chunks);

        for index in start_index..end_index {
            self.load_chunk(index).await?;
        }

        Ok(())
    }

    /// Pre-chunk the entire file to disk cache on startup
    /// This creates all chunks and saves them to disk for faster subsequent access
    pub async fn prechunk_file(&self) -> Result<(), BoxError> {
        if self.config.cache_dir.is_none() {
            println!("  ⚠ Disk caching disabled, skipping pre-chunking");
            return Ok(());
        }

        let cache_dir = self.config.cache_dir.as_ref().unwrap();

        // Check if chunks already exist
        let first_chunk_path = self.get_chunk_cache_path(cache_dir, 0);
        let last_chunk_path = self.get_chunk_cache_path(cache_dir, self.total_chunks - 1);

        if tokio::fs::metadata(&first_chunk_path).await.is_ok() &&
           tokio::fs::metadata(&last_chunk_path).await.is_ok() {
            println!("  ✓ Chunks already exist in cache, skipping pre-chunking");
            return Ok(());
        }

        println!("  → Pre-chunking file into {} chunks...", self.total_chunks);
        println!("  → Chunk size: {} KB", self.config.chunk_size / 1024);
        println!("  → Cache directory: {}", cache_dir.display());

        let start_time = std::time::Instant::now();
        let mut chunks_created = 0;

        // Create chunks in batches to show progress
        let batch_size = 10;
        for batch_start in (0..self.total_chunks).step_by(batch_size) {
            let batch_end = (batch_start + batch_size).min(self.total_chunks);

            // Process batch in parallel
            let mut tasks = Vec::new();
            for index in batch_start..batch_end {
                let processor = self.clone_ref();
                let task = tokio::spawn(async move {
                    processor.load_chunk(index).await
                });
                tasks.push(task);
            }

            // Wait for batch to complete
            for task in tasks {
                match task.await {
                    Ok(Ok(_)) => chunks_created += 1,
                    Ok(Err(e)) => eprintln!("  ✗ Error creating chunk: {}", e),
                    Err(e) => eprintln!("  ✗ Task error: {}", e),
                }
            }

            // Show progress
            let progress = (chunks_created as f64 / self.total_chunks as f64) * 100.0;
            println!("  → Progress: {}/{} chunks ({:.1}%)", chunks_created, self.total_chunks, progress);
        }

        let elapsed = start_time.elapsed();
        println!("  ✓ Pre-chunking completed in {:.2}s", elapsed.as_secs_f64());
        println!("  ✓ Created {} chunks ({:.2} MB total)",
            chunks_created,
            (self.file_size as f64) / 1_048_576.0
        );

        Ok(())
    }
}

/// Sample extraction from chunks for RTSP streaming
pub struct ChunkedSampleReader {
    processor: Arc<ChunkProcessor>,
    current_chunk: Option<MediaChunk>,
    current_chunk_index: usize,
}

impl ChunkedSampleReader {
    pub fn new(processor: Arc<ChunkProcessor>) -> Self {
        Self {
            processor,
            current_chunk: None,
            current_chunk_index: 0,
        }
    }

    /// Read data at a specific offset
    pub async fn read_at_offset(&mut self, offset: u64, size: usize) -> Result<Bytes, BoxError> {
        let chunk_index = self.processor.chunk_index_for_offset(offset);

        // Load chunk if needed
        if self.current_chunk.is_none() || self.current_chunk_index != chunk_index {
            self.current_chunk = Some(self.processor.load_chunk(chunk_index).await?);
            self.current_chunk_index = chunk_index;
        }

        let chunk = self.current_chunk.as_ref().unwrap();
        let offset_in_chunk = (offset - chunk.offset) as usize;

        // Check if we need to read across chunk boundaries
        if offset_in_chunk + size <= chunk.size {
            // Data is within current chunk
            Ok(chunk.data.slice(offset_in_chunk..offset_in_chunk + size))
        } else {
            // Data spans multiple chunks
            let mut result = Vec::with_capacity(size);
            let mut remaining = size;
            let mut current_offset = offset;

            while remaining > 0 {
                let current_chunk_idx = self.processor.chunk_index_for_offset(current_offset);
                let current_chunk = self.processor.load_chunk(current_chunk_idx).await?;

                let offset_in_current = (current_offset - current_chunk.offset) as usize;
                let available = current_chunk.size - offset_in_current;
                let to_read = remaining.min(available);

                result.extend_from_slice(&current_chunk.data[offset_in_current..offset_in_current + to_read]);

                remaining -= to_read;
                current_offset += to_read as u64;
            }

            Ok(Bytes::from(result))
        }
    }

    /// Seek to a specific offset
    pub async fn seek(&mut self, offset: u64) -> Result<(), BoxError> {
        let chunk_index = self.processor.chunk_index_for_offset(offset);
        self.current_chunk = Some(self.processor.load_chunk(chunk_index).await?);
        self.current_chunk_index = chunk_index;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_chunk_calculation() {
        let config = ChunkConfig {
            chunk_size: 1024,
            buffer_ahead: 2,
            max_cache_size: 5,
        };

        // Create a temporary test file would go here
        // This is a placeholder for actual testing
    }
}
