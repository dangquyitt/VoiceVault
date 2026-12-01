use std::panic;
use std::thread::{self, Scope, ScopedJoinHandle};
use std::time::Duration;

use anyhow::{Context, Result};
use tracing::{debug, info, warn};
use tracing_subscriber::EnvFilter;
use voice_vault::audio::{AudioPipe, PipeError};

const FRAME_BYTES: usize = 320;
const PIPE_CAPACITY: usize = FRAME_BYTES * 4;
const FRAMES_TO_PRODUCE: u8 = 20;
const PRODUCER_INTERVAL: Duration = Duration::from_millis(10);
const CONSUMER_INTERVAL: Duration = Duration::from_millis(20);

fn main() -> Result<()> {
    init_tracing();

    let pipe = AudioPipe::new(PIPE_CAPACITY);
    info!(
        capacity = pipe.capacity(),
        frame_bytes = FRAME_BYTES,
        "audio pipe created"
    );

    thread::scope(|scope| run_pipeline(scope, &pipe))?;

    let stats = pipe.stats();
    info!(
        dropped = stats.dropped,
        buffered = stats.len,
        "pipeline finished"
    );
    Ok(())
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_thread_names(true)
        .init();
}

fn run_pipeline<'scope>(scope: &'scope Scope<'scope, '_>, pipe: &'scope AudioPipe) -> Result<()> {
    let consumer = spawn_named(scope, "consumer", move || consume(pipe))?;
    let producer = spawn_named(scope, "producer", move || produce(pipe));

    let producer_result = producer.and_then(|handle| join(handle).context("producer failed"));
    pipe.close();
    let consumer_result = join(consumer).context("consumer failed");

    producer_result?;
    let frames = consumer_result?;
    info!(frames, "consumer drained the pipe");
    Ok(())
}

fn spawn_named<'scope, T: Send + 'scope>(
    scope: &'scope Scope<'scope, '_>,
    name: &str,
    work: impl FnOnce() -> T + Send + 'scope,
) -> Result<ScopedJoinHandle<'scope, T>> {
    thread::Builder::new()
        .name(name.to_owned())
        .spawn_scoped(scope, work)
        .with_context(|| format!("failed to spawn {name} thread"))
}

fn join<T>(handle: ScopedJoinHandle<'_, T>) -> T {
    handle
        .join()
        .unwrap_or_else(|payload| panic::resume_unwind(payload))
}

fn produce(pipe: &AudioPipe) -> Result<(), PipeError> {
    for frame_id in 0..FRAMES_TO_PRODUCE {
        let frame = [frame_id; FRAME_BYTES];
        let dropped_before = pipe.dropped();

        pipe.write(&frame)?;

        let dropped_now = pipe.dropped();
        if dropped_now > dropped_before {
            warn!(
                frame_id,
                dropped = dropped_now - dropped_before,
                total_dropped = dropped_now,
                "pipe overflowed, oldest audio discarded"
            );
        } else {
            debug!(frame_id, buffered = pipe.len(), "frame written");
        }

        thread::sleep(PRODUCER_INTERVAL);
    }

    info!("producer finished");
    Ok(())
}

fn consume(pipe: &AudioPipe) -> Result<u64, PipeError> {
    let mut frame = [0u8; FRAME_BYTES];
    let mut frames = 0;

    loop {
        let n = pipe.read(&mut frame)?;
        if n == 0 {
            return Ok(frames);
        }

        frames += 1;
        info!(
            frame_id = frame[0],
            bytes = n,
            buffered = pipe.len(),
            "frame consumed"
        );
        thread::sleep(CONSUMER_INTERVAL);
    }
}
