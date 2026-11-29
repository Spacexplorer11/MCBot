use async_zip::tokio::read::seek::ZipFileReader;
use reqwest::Client;
use sentry::metrics::{counter, distribution};
use sentry::protocol::Unit;
use serde_json::Value;
use sha1::{Digest, Sha1};
use std::env;
use std::time::Duration;
use tokio::{fs::File, io::BufReader};
use tokio_util::compat::TokioAsyncWriteCompatExt;
use tracing::{debug, info, trace, warn};

const MAX_RETRY_ATTEMPTS: u32 = 3;

#[tracing::instrument(name = "client_jar_fetching_pipeline", skip(client))]
pub async fn fetch_client_jar(client: &Client) -> ZipFileReader<BufReader<File>> {
    trace!("Entering fetch_client_jar pipeline");
    info!("Initiated step 1 of fetching client.jar - (version manifest)");

    let mut client_jar_version_path = env::current_exe()
        .expect("Failed to get current executable path")
        .parent()
        .expect("Failed to get executable directory")
        .to_path_buf();
    client_jar_version_path.push("assets");
    client_jar_version_path.push("version.txt");

    let mut client_jar_path = env::current_exe()
        .expect("Failed to get current executable path")
        .parent()
        .expect("Failed to get executable directory")
        .to_path_buf();
    client_jar_path.push("assets");
    client_jar_path.push("client.jar");

    'network: {
        debug!("Sending request to Mojang version manifest endpoint");
        let json_data = match send_with_retry(
            client,
            "https://launchermeta.mojang.com/mc/game/version_manifest_v2.json",
            "An error occurred when fetching the version manifest (Step 1 of item fetching)",
        )
        .await
        {
            Ok(json) => json,
            Err(reason) => {
                if tokio::fs::metadata(&client_jar_path).await.is_err() {
                    panic!("{reason}");
                }
                warn!(%reason, ?client_jar_path, "Could not fetch version manifest, falling back to local client.jar");
                sentry::capture_message(
                    &format!(
                        "Version manifest fetch failed, falling back to local client.jar: {reason}"
                    ),
                    sentry::Level::Error,
                );
                break 'network;
            }
        };
        let latest_version = &json_data["latest"]["release"]
            .as_str()
            .expect("Could not find latest release version string");
        let versions = &json_data["versions"]
            .as_array()
            .expect("Versions part was not array?");

        let current_version_object = versions
            .iter()
            .find(|v| v["id"].as_str() == Some(latest_version))
            .expect("Could not find the latest version object in the versions array");

        let package_url = current_version_object["url"]
            .as_str()
            .expect("Could not get package URL as a string");

        info!(
            "Step 1 complete, version manifest successfully fetched! Fun fact, the latest version is {latest_version}"
        );

        let mut version_valid = false;

        trace!(
            ?client_jar_version_path,
            ?client_jar_path,
            "Checking local client.jar cache"
        );
        match tokio::fs::read_to_string(&client_jar_version_path).await {
            Ok(version) => {
                debug!(cached_version = %version.trim(), %latest_version, "Read cached version file");
                if version.trim() == *latest_version
                    && tokio::fs::metadata(&client_jar_path).await.is_ok()
                {
                    info!(
                        "Skipping fetching client.jar as it already exists and is the latest version."
                    );
                    version_valid = true;
                } else {
                    warn!(cached_version = %version.trim(), %latest_version, "Cached client.jar is outdated, will re-fetch");
                    info!("Initiated step 2 of fetching items (client.jar url)");
                }
            }
            Err(error) => {
                warn!(
                    ?error,
                    "An error occurred when reading the version.txt for client.jar. *This error may be expected*. On the first run an error is expected as no version.txt exists."
                )
            }
        }

        if !version_valid {
            counter("client.jar.fetch", 1)
                .attribute("source", "network")
                .capture();
            debug!(%package_url, "Fetching package metadata from Mojang (step 2)");
            let package_json = match send_with_retry(
                client,
                package_url,
                "An error occurred when fetching the package url (Step 2 of item fetching)",
            )
            .await
            {
                Ok(json) => json,
                Err(reason) => {
                    if tokio::fs::metadata(&client_jar_path).await.is_err() {
                        panic!("{reason}");
                    }
                    warn!(%reason, path = ?client_jar_path, "Could not fetch package metadata, falling back to local client.jar");
                    sentry::capture_message(
                        &format!(
                            "Package metadata fetch failed, falling back to local client.jar: {reason}"
                        ),
                        sentry::Level::Error,
                    );
                    break 'network;
                }
            };
            let client_jar_url = package_json["downloads"]["client"]["url"]
                .as_str()
                .expect("Client jar url not a string???");
            let client_jar_sha1 = package_json["downloads"]["client"]["sha1"]
                .as_str()
                .expect("Client jar sha1 not a string???");

            info!("Step 2 complete, client.jar url successfully fetched");
            info!(%client_jar_url, "Initiated step 3 of fetching items (client.jar itself)");

            let mut client_jar_bytes: Option<Vec<u8>> = None;
            let mut download_error = String::new();

            for attempt in 1..=MAX_RETRY_ATTEMPTS {
                let result: Result<Vec<u8>, String> = async {
                    let response = client
                        .get(client_jar_url)
                        .send()
                        .await
                        .map_err(|error| format!("GET request failed: {error}"))?
                        .error_for_status()
                        .map_err(|error| {
                            format!("GET request returned an error status: {error}")
                        })?;
                    let bytes = response
                        .bytes()
                        .await
                        .map_err(|error| format!("Failed to read client.jar bytes: {error}"))?
                        .to_vec();

                    let actual_sha1 = hex::encode(Sha1::digest(&bytes));
                    if actual_sha1 != client_jar_sha1 {
                        return Err(format!(
                            "checksum mismatch: expected {client_jar_sha1}, got {actual_sha1}"
                        ));
                    }
                    Ok(bytes)
                }
                .await;

                match result {
                    Ok(bytes) => {
                        client_jar_bytes = Some(bytes);
                        break;
                    }
                    Err(reason) => {
                        warn!(%client_jar_url, attempt, max_attempts = MAX_RETRY_ATTEMPTS, %reason, "Could not download client.jar, retrying");
                        download_error = reason;
                        if attempt < MAX_RETRY_ATTEMPTS {
                            tokio::time::sleep(Duration::from_secs(1 << (attempt - 1))).await;
                        }
                    }
                }
            }

            if client_jar_bytes.is_none() {
                if tokio::fs::metadata(&client_jar_path).await.is_err() {
                    panic!(
                        "Could not download client.jar after {MAX_RETRY_ATTEMPTS} attempts and no local copy exists to fall back to: {download_error}"
                    );
                }
                warn!(%download_error, ?client_jar_path, "Could not download client.jar, falling back to local copy");
                sentry::capture_message(
                    &format!(
                        "client.jar download failed, falling back to local copy: {download_error}"
                    ),
                    sentry::Level::Error,
                );
            }

            if let Some(client_jar_bytes) = client_jar_bytes {
                debug!(
                    size_bytes = client_jar_bytes.len(),
                    "client.jar bytes received"
                );
                distribution("client.jar.size_bytes", client_jar_bytes.len() as f64)
                    .unit(Unit::Byte)
                    .capture();
                if let Some(parent) = client_jar_path.parent() {
                    match tokio::fs::create_dir_all(parent).await {
                        Ok(..) => debug!("Created parent assets directory"),
                        Err(error) => {
                            warn!(
                                ?error,
                                "An error occurred creating the assets directory. The items will now only be in memory and will need to be redownloaded on restart."
                            )
                        }
                    }
                }

                match tokio::fs::write(&client_jar_path, &client_jar_bytes).await {
                    Ok(..) => {
                        info!(?client_jar_path, "Saved client.jar to disk");
                        match tokio::fs::write(client_jar_version_path, latest_version.as_bytes())
                            .await
                        {
                            Ok(..) => {
                                info!(version = %latest_version, "Successfully saved client.jar's version in a txt file")
                            }
                            Err(e) => {
                                warn!(
                                    error = ?e,
                                    "An error occurred when saving the version file for client.jar. This will result in it being redownloaded on restart."
                                );
                            }
                        }
                    }
                    Err(error) => {
                        warn!(
                            ?error,
                            "An error occurred saving the client.jar to the local disk. The items will now only be in memory and will need to be redownloaded on restart."
                        )
                    }
                };
            }
        } else {
            counter("client.jar.fetch", 1)
                .attribute("source", "cache")
                .capture();
            debug!("Skipped download — using cached client.jar");
        }
    }

    debug!("Opening client.jar as a buffered file for zip reading (step 4)");
    let client_jar_bufreader = BufReader::new(
        File::open(client_jar_path)
            .await
            .expect("Unable to read client.jar"),
    )
    .compat_write();

    let reader = ZipFileReader::new(client_jar_bufreader)
        .await
        .expect("Failed to read the bufreader?? (Step 4 of item fetching / reading now)");
    info!("client.jar successfully opened and ready for zip reading");
    reader
}

#[tracing::instrument(name = "send_with_retry", skip(client))]
pub async fn send_with_retry(
    client: &Client,
    url: &str,
    error_message: &str,
) -> Result<Value, String> {
    for attempt in 1..=MAX_RETRY_ATTEMPTS {
        let result = async {
            let response = client.get(url).send().await?.error_for_status()?;
            trace!(%url, attempt, status = %response.status(), "Response received");
            response.json::<Value>().await
        }
        .await;

        match result {
            Ok(json) => {
                trace!(%url, attempt, "Request succeeded");
                return Ok(json);
            }
            Err(error) if attempt == MAX_RETRY_ATTEMPTS => {
                return Err(format!(
                    "{error_message} (url: {url}, after {MAX_RETRY_ATTEMPTS} attempts): {error}"
                ));
            }
            Err(error) => {
                warn!(%url, attempt, max_attempts = MAX_RETRY_ATTEMPTS, ?error, "{error_message}, retrying");
                tokio::time::sleep(Duration::from_secs(1 << (attempt - 1))).await;
            }
        }
    }

    unreachable!("Loop always returns or fails")
}
