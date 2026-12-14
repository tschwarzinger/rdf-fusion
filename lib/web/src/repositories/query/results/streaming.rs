use crate::error::{RdfFusionServerError, error_message};
use crate::task_stream::TaskBoundStream;
use anyhow::anyhow;
use axum::body::{Body, Bytes};
use axum::http::StatusCode;
use axum::http::header::CONTENT_TYPE;
use axum::response::Response;
use datafusion::common::runtime::SpawnedTask;
use futures::future::Either;
use futures::{Stream, StreamExt, future, stream};
use std::io::BufWriter;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tracing::error;

/// A chunk of a response body, or the error that ended it.
type Chunk = anyhow::Result<Bytes>;

/// The capacity of the writer that [`ChunkSender::writer`] returns.
///
/// Serializers write many small pieces (e.g., every quote and comma), and every write to a
/// [`SharedBuffer`] takes a lock. The writer collects them and passes them on once it is full,
/// which also decides the size of the chunks of the response body.
pub const WRITE_BUFFER_SIZE: usize = 64 * 1024;

/// A writer whose bytes can be taken out while another owner keeps writing to it.
///
/// Serializers own their writer, so the producer of a streamed response writes into a
/// [`SharedBuffer`] and takes the accumulated bytes out of a clone of it.
#[derive(Clone, Default)]
pub struct SharedBuffer(Arc<Mutex<Vec<u8>>>);

impl SharedBuffer {
    /// Extracts the accumulated bytes and resets the inner buffer.
    fn take_bytes(&self) -> Option<Bytes> {
        let mut guard = self.0.lock().unwrap();
        if guard.is_empty() {
            None
        } else {
            Some(Bytes::from(std::mem::take(&mut *guard)))
        }
    }
}

impl std::io::Write for SharedBuffer {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Passes the bytes that a producer serializes on to the response body.
#[derive(Clone)]
pub struct ChunkSender {
    tx: mpsc::Sender<Chunk>,
    buffer: SharedBuffer,
    /// Whether a chunk has been sent, which commits the response to a `200 OK`.
    started: Arc<AtomicBool>,
}

impl ChunkSender {
    /// The writer that the producer serializes into.
    ///
    /// The writer passes bytes on to [`Self::maybe_flush`] only once it holds [`WRITE_BUFFER_SIZE`]
    /// bytes or is flushed or dropped. Dropping it on an error thus still passes on the bytes
    /// serialized before the error.
    pub fn writer(&self) -> BufWriter<SharedBuffer> {
        BufWriter::with_capacity(WRITE_BUFFER_SIZE, self.buffer())
    }

    /// The unbuffered writer behind [`Self::writer`].
    fn buffer(&self) -> SharedBuffer {
        self.buffer.clone()
    }

    /// Sends the bytes passed on since the last flush as one chunk of the response body.
    ///
    /// Does nothing if there are none, so it can be called after every serialized item.
    /// Fails if the client has gone away, which ends the producer early.
    pub async fn maybe_flush(&self) -> anyhow::Result<()> {
        if let Some(chunk) = self.buffer.take_bytes() {
            self.tx
                .send(Ok(chunk))
                .await
                .map_err(|_| anyhow!("The client has disconnected"))?;
            self.started.store(true, Ordering::Relaxed);
        }
        Ok(())
    }

    /// Sends the remaining bytes, followed by `error` if the producer failed.
    async fn finish(&self, result: anyhow::Result<()>) {
        let result = match result {
            Ok(()) => self.maybe_flush().await,
            Err(error) => Err(error),
        };
        if let Err(error) = result {
            // Once the response has started, the bytes serialized before the error precede it.
            // Before that, they are dropped, as the error replaces the response.
            if self.started.load(Ordering::Relaxed) && self.maybe_flush().await.is_err() {
                return;
            }
            let _ = self.tx.send(Err(error)).await;
        }
    }
}

/// Streams the bytes that `produce` serializes as the body of a response.
///
/// The status is only decided once the first chunk arrives: if `produce` fails before a chunk is
/// sent (i.e., within the first [`WRITE_BUFFER_SIZE`] bytes when using [`ChunkSender::writer`]),
/// the result is an error (a 500) instead of a `200 OK`. An error that occurs after
/// the first chunk is logged, appended to the body as `\n\n<error>`, and then aborts the body, so
/// that clients notice that the response is incomplete.
pub async fn stream_response<F, Fut>(
    content_type: &'static str,
    produce: F,
) -> Result<Response, RdfFusionServerError>
where
    F: FnOnce(ChunkSender) -> Fut,
    Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
{
    let (tx, mut rx) = mpsc::channel(4);
    let sender = ChunkSender {
        tx,
        buffer: SharedBuffer::default(),
        started: Arc::new(AtomicBool::new(false)),
    };
    let task_sender = sender.clone();
    let producer = produce(sender);
    let task = SpawnedTask::spawn(async move {
        let result = producer.await;
        task_sender.finish(result).await;
    });

    let body = match rx.recv().await {
        Some(Ok(first_chunk)) => {
            // The body stream owns the task, as dropping the task handle aborts the task.
            let rest = with_error_trailer(ReceiverStream::new(rx));
            let body = stream::once(future::ready(Ok(first_chunk))).chain(rest);
            Body::from_stream(TaskBoundStream::new(body, task))
        }
        Some(Err(error)) => return Err(RdfFusionServerError::Internal(error)),
        // The producer finished without any output, or it panicked.
        None => {
            task.join()
                .await
                .map_err(|e| RdfFusionServerError::Internal(e.into()))?;
            Body::empty()
        }
    };

    Response::builder()
        .status(StatusCode::OK)
        .header(CONTENT_TYPE, content_type)
        .body(body)
        .map_err(|e| RdfFusionServerError::Internal(e.into()))
}

/// Logs an error in `chunks` and writes it as `\n\n<error>` before passing the error on.
fn with_error_trailer(
    chunks: impl Stream<Item = Chunk> + Unpin,
) -> impl Stream<Item = Chunk> + Unpin {
    chunks.flat_map(|chunk| match chunk {
        Ok(bytes) => Either::Left(stream::once(future::ready(Ok(bytes)))),
        Err(error) => {
            let message = error_message(&error);
            error!("Query failed while streaming the response: {message}");
            let trailer = Bytes::from(format!("\n\n{message}"));
            Either::Right(stream::iter([Ok(trailer), Err(error)]))
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::repositories::query::results::test_utils::body_frames;
    use anyhow::bail;
    use std::io::Write;

    fn internal_message(result: Result<Response, RdfFusionServerError>) -> String {
        match result {
            Err(RdfFusionServerError::Internal(error)) => error_message(&error),
            Err(other) => panic!("Unexpected error: {other}"),
            Ok(response) => panic!("Unexpected response: {}", response.status()),
        }
    }

    #[tokio::test]
    async fn test_stream_response_streams_chunks() {
        let response = stream_response("text/plain", |sender| async move {
            sender.buffer().write_all(b"a")?;
            sender.maybe_flush().await?;
            sender.buffer().write_all(b"b")?;
            Ok(())
        })
        .await
        .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[CONTENT_TYPE], "text/plain");
        assert_eq!(body_frames(response).await, ["a", "b"]);
    }

    #[tokio::test]
    async fn test_stream_response_without_output_is_empty() {
        let response = stream_response("text/plain", |_| async move { Ok(()) })
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert!(body_frames(response).await.is_empty());
    }

    #[tokio::test]
    async fn test_stream_response_error_before_first_chunk_is_internal() {
        let result = stream_response("text/plain", |sender| async move {
            // Bytes that were never flushed do not commit to a successful response.
            sender.buffer().write_all(b"a")?;
            bail!("boom")
        })
        .await;

        assert_eq!(internal_message(result), "boom");
    }

    #[tokio::test]
    async fn test_stream_response_panic_before_first_chunk_is_internal() {
        let result = stream_response("text/plain", |_| async move {
            panic!("boom");
        })
        .await;

        assert!(internal_message(result).contains("panic"));
    }

    #[tokio::test]
    async fn test_stream_response_error_after_first_chunk_is_appended() {
        let response = stream_response("text/plain", |sender| async move {
            sender.buffer().write_all(b"a")?;
            sender.maybe_flush().await?;
            sender.buffer().write_all(b"b")?;
            bail!("boom")
        })
        .await
        .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            body_frames(response).await,
            ["a", "b", "\n\nboom", "<error: boom>"]
        );
    }
}
