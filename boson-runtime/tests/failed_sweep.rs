//! The worker's failed-job retention sweep is opt-in and deletes only old failed jobs.

use std::sync::Arc;
use std::time::Duration;

use boson_backend_mem::MemQueueBackend;
use boson_core::{Job, JobStatus, JsonExecutionContextFactory, QueueBackend, Result};
use boson_runtime::Boson;
use chrono::Utc;
use serde_json::json;

fn failed_job(age_days: i64) -> Job {
    let mut job = Job::new("sweep-test", json!({}), json!({}), 0, "global", 0, None);
    job.status = JobStatus::Failed;
    job.created_at = Utc::now() - chrono::Duration::days(age_days);
    job
}

async fn seeded_backend() -> Result<(Arc<MemQueueBackend>, Job, Job)> {
    let backend = Arc::new(MemQueueBackend::new());
    let old = failed_job(30);
    let recent = failed_job(1);
    backend.upsert_job(&old).await?;
    backend.upsert_job(&recent).await?;
    Ok((backend, old, recent))
}

#[tokio::test]
async fn sweep_deletes_old_failed_jobs_when_retention_set() -> Result<()> {
    let (backend, old, recent) = seeded_backend().await?;
    let _boson = Boson::builder()
        .queue_backend(backend.clone())
        .execution_context_factory(JsonExecutionContextFactory)
        .failed_retention(boson_core::DEFAULT_FAILED_RETENTION)
        .build()?;
    for _ in 0..100 {
        if backend.get_job(&old.job_id).await?.is_none() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(backend.get_job(&old.job_id).await?.is_none());
    assert!(backend.get_job(&recent.job_id).await?.is_some());
    Ok(())
}

#[tokio::test]
async fn no_sweep_without_retention() -> Result<()> {
    let (backend, old, _recent) = seeded_backend().await?;
    let _boson = Boson::builder()
        .queue_backend(backend.clone())
        .execution_context_factory(JsonExecutionContextFactory)
        .build()?;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(backend.get_job(&old.job_id).await?.is_some());
    Ok(())
}
