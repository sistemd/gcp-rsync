use anyhow::{anyhow, Context, Result};
use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use clap::Parser;
use futures::stream::{self, StreamExt};
use google_cloud_storage::client::{Client, ClientConfig};
use google_cloud_storage::http::objects::get::GetObjectRequest;
use google_cloud_storage::http::objects::upload::{Media, UploadObjectRequest, UploadType};
use google_cloud_storage::http::Error as GcsError;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::fs::File;
use tokio::io::AsyncReadExt;
use tokio_util::io::ReaderStream;
use tracing::{info, warn};
use walkdir::WalkDir;

const WORKERS: usize = 48;
const UPLOAD_CHUNK: usize = 8 * 1024 * 1024;

#[derive(Parser, Debug)]
#[command(about = "Sync a local folder to a GCS bucket using CRC32C comparison")]
struct Args {
    /// Local folder to sync (recursive)
    #[arg(short, long)]
    source: PathBuf,
    /// Destination GCS bucket name
    #[arg(short, long)]
    bucket: String,
    /// Optional prefix (subdirectory) inside the bucket
    #[arg(long, default_value = "")]
    prefix: String,
    /// Read buffer size in bytes used while hashing local files
    #[arg(long, default_value_t = 3 * 1024 * 1024 * 1024)]
    buffer_size: usize,
    /// Number of files processed in parallel
    #[arg(long, default_value_t = WORKERS)]
    concurrency: usize,
}

#[tokio::main(flavor = "multi_thread", worker_threads = 48)]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_target(false)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = Args::parse();

    let source = args
        .source
        .canonicalize()
        .with_context(|| format!("source folder {:?} not found", args.source))?;
    if !source.is_dir() {
        return Err(anyhow!("{} is not a directory", source.display()));
    }

    let config = ClientConfig::default()
        .with_auth()
        .await
        .context("failed to load GCP credentials (set GOOGLE_APPLICATION_CREDENTIALS or run `gcloud auth application-default login`)")?;
    let client = Arc::new(Client::new(config));

    let files: Vec<PathBuf> = WalkDir::new(&source)
        .into_iter()
        .filter_map(|e| e.ok())
        .filter(|e| e.file_type().is_file())
        .map(|e| e.into_path())
        .collect();

    info!(
        "syncing {} files from {} to gs://{}/{}",
        files.len(),
        source.display(),
        args.bucket,
        args.prefix
    );

    let bucket = Arc::new(args.bucket);
    let prefix = Arc::new(args.prefix);
    let source = Arc::new(source);
    let buffer_size = args.buffer_size;

    let results: Vec<Result<()>> = stream::iter(files)
        .map(|path| {
            let client = client.clone();
            let bucket = bucket.clone();
            let prefix = prefix.clone();
            let source = source.clone();
            tokio::spawn(async move {
                let object = object_name(&source, &prefix, &path);
                sync_file(&client, &bucket, &object, &path, buffer_size).await
            })
        })
        .buffer_unordered(args.concurrency)
        .map(|join| match join {
            Ok(res) => res,
            Err(e) => Err(anyhow!("task join error: {e}")),
        })
        .collect()
        .await;

    let failures: Vec<&anyhow::Error> = results.iter().filter_map(|r| r.as_ref().err()).collect();
    if !failures.is_empty() {
        for e in &failures {
            warn!("{e:#}");
        }
        return Err(anyhow!("{} file(s) failed", failures.len()));
    }

    info!("done");
    Ok(())
}

fn object_name(source_root: &Path, prefix: &str, path: &Path) -> String {
    let rel = path
        .strip_prefix(source_root)
        .expect("walked path is descendant of source root");
    let rel_str = rel
        .components()
        .map(|c| c.as_os_str().to_string_lossy().into_owned())
        .collect::<Vec<_>>()
        .join("/");
    let prefix = prefix.trim_matches('/');
    if prefix.is_empty() {
        rel_str
    } else {
        format!("{prefix}/{rel_str}")
    }
}

async fn sync_file(
    client: &Client,
    bucket: &str,
    object: &str,
    path: &Path,
    buffer_size: usize,
) -> Result<()> {
    let existing = client
        .get_object(&GetObjectRequest {
            bucket: bucket.to_string(),
            object: object.to_string(),
            ..Default::default()
        })
        .await;

    match existing {
        Ok(meta) => {
            info!("comparing {object}");
            let local = compute_crc32c(path, buffer_size).await?;
            let remote = meta
                .crc32c
                .as_deref()
                .map(decode_crc32c)
                .transpose()
                .with_context(|| format!("decoding remote crc32c for {object}"))?;
            if Some(local) == remote {
                info!("skipped {object} (hash match)");
                return Ok(());
            }
        }
        Err(e) if is_not_found(&e) => {}
        Err(e) => {
            return Err(anyhow::Error::new(e).context(format!("metadata fetch for {object}")));
        }
    }

    info!("copying {object}");
    upload(client, bucket, object, path)
        .await
        .with_context(|| format!("uploading {object}"))?;
    info!("finished copying {object}");
    Ok(())
}

fn is_not_found(e: &GcsError) -> bool {
    matches!(e, GcsError::Response(r) if r.code == 404)
}

async fn compute_crc32c(path: &Path, buffer_size: usize) -> Result<u32> {
    let mut file = File::open(path)
        .await
        .with_context(|| format!("opening {}", path.display()))?;
    let mut buf = vec![0u8; buffer_size];
    let mut crc: u32 = 0;
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        crc = crc32c::crc32c_append(crc, &buf[..n]);
    }
    Ok(crc)
}

fn decode_crc32c(b64: &str) -> Result<u32> {
    let bytes = STANDARD.decode(b64).context("base64 decode")?;
    let arr: [u8; 4] = bytes
        .try_into()
        .map_err(|_| anyhow!("crc32c metadata is not 4 bytes"))?;
    Ok(u32::from_be_bytes(arr))
}

async fn upload(client: &Client, bucket: &str, object: &str, path: &Path) -> Result<()> {
    let file = File::open(path)
        .await
        .with_context(|| format!("opening {}", path.display()))?;
    let stream = ReaderStream::with_capacity(file, UPLOAD_CHUNK);
    let upload_type = UploadType::Simple(Media::new(object.to_string()));
    client
        .upload_streamed_object(
            &UploadObjectRequest {
                bucket: bucket.to_string(),
                ..Default::default()
            },
            stream,
            &upload_type,
        )
        .await?;
    Ok(())
}
