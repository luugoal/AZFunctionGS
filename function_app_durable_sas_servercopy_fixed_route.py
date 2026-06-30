import json
import logging
import os
import time
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional

import azure.functions as func
import azure.durable_functions as df
from azure.core.exceptions import ResourceExistsError, ResourceNotFoundError
from azure.storage.blob import (
    BlobSasPermissions,
    BlobServiceClient,
    generate_blob_sas,
)
from azure.storage.fileshare import ShareServiceClient

app = df.DFApp(http_auth_level=func.AuthLevel.FUNCTION)

CHUNK_SIZE = 4 * 1024 * 1024
DEFAULT_SAS_EXPIRY_HOURS = 24
COPY_POLL_SECONDS = 10
COPY_TIMEOUT_SECONDS = 14_400  # 4 hours


@app.route(route="StartParquetLifecycle", methods=["POST"])
@app.durable_client_input(client_name="client")
async def durable_http_start(
    req: func.HttpRequest,
    client: df.DurableOrchestrationClient,
) -> func.HttpResponse:
    """
    Fixed HTTP starter route for ADF.
    ADF should call:
    /api/StartParquetLifecycle?code=<function-key>
    """
    try:
        payload = req.get_json()
    except ValueError:
        return json_response({"status": "Failed", "error": "HTTP request does not contain valid JSON data"}, 400)

    if not isinstance(payload, dict):
        return json_response({"status": "Failed", "error": "Request body must be a JSON object"}, 400)

    payload["jobId"] = payload.get("jobId") or str(uuid.uuid4())
    payload["processDev"] = to_bool(payload.get("processDev", True))
    payload["processProd"] = to_bool(payload.get("processProd", False))
    payload["deleteSource"] = to_bool(payload.get("deleteSource", True))

    missing = validate_request(payload)
    if missing:
        return json_response({"status": "Failed", "error": f"Missing required fields: {missing}"}, 400)

    instance_id = await client.start_new("ParquetLifecycleOrchestrator", None, payload)
    return client.create_check_status_response(req, instance_id)


@app.orchestration_trigger(context_name="context")
def ParquetLifecycleOrchestrator(context: df.DurableOrchestrationContext):
    payload = context.get_input()
    result = yield context.call_activity("ProcessParquetLifecycleActivity", payload)
    return result


@app.activity_trigger(input_name="payload")
def ProcessParquetLifecycleActivity(payload: Dict[str, Any]) -> Dict[str, Any]:
    """
    Performs the actual file lifecycle:
      - Generates SAS URL for the source blob
      - Server-side copies source blob to Dev Azure File Share as *_INPROGRESS.parquet when processDev=true
      - Renames *_INPROGRESS.parquet to final .parquet only after copy is complete and verified
      - Server-side copies source blob to Prod Azure File Share as *_INPROGRESS.parquet when processProd=true
      - Renames *_INPROGRESS.parquet to final .parquet only after copy is complete and verified
      - Server-side archives source blob
      - Deletes source blob when deleteSource=true
    """
    job_id = payload.get("jobId", "unknown")
    logging.info("Starting parquet lifecycle jobId=%s", job_id)

    process_dev = to_bool(payload.get("processDev", True))
    process_prod = to_bool(payload.get("processProd", False))
    delete_source = to_bool(payload.get("deleteSource", True))

    source_blob_conn = get_setting(payload["sourceBlobConnectionName"])
    archive_blob_conn = get_setting(payload["archiveBlobConnectionName"])

    source_container = payload["sourceContainer"]
    source_blob_path = join_path(payload["sourceFolderPath"], payload["sourceFileName"])
    archive_container = payload["archiveContainer"]
    archive_blob_path = join_path(payload["archiveFolderPath"], payload["sourceFileName"])

    final_file_name = payload["finalFileName"]
    inprogress_file_name = build_inprogress_name(final_file_name)

    source_blob_client = get_blob_client(source_blob_conn, source_container, source_blob_path)
    if not source_blob_client.exists():
        raise FileNotFoundError(f"Source blob not found: {source_container}/{source_blob_path}")

    source_props = source_blob_client.get_blob_properties()
    source_size = source_props.size
    source_sas_url = build_blob_read_sas_url(
        connection_string=source_blob_conn,
        container_name=source_container,
        blob_name=source_blob_path,
        expiry_hours=int(payload.get("sasExpiryHours", DEFAULT_SAS_EXPIRY_HOURS)),
    )

    result: Dict[str, Any] = {
        "status": "Running",
        "jobId": job_id,
        "sourceBlob": f"{source_container}/{source_blob_path}",
        "sourceSize": source_size,
        "finalFileName": final_file_name,
        "inProgressFileName": inprogress_file_name,
        "processDev": process_dev,
        "processProd": process_prod,
        "deleteSource": delete_source,
    }

    if process_dev:
        dev_conn = get_setting(payload["devFileConnectionName"])
        result["dev"] = server_copy_blob_to_file_share_with_safe_rename(
            source_sas_url=source_sas_url,
            file_connection_string=dev_conn,
            share_name=payload["devFileShare"],
            folder_path=payload["devFolderPath"],
            inprogress_file_name=inprogress_file_name,
            final_file_name=final_file_name,
            expected_size=source_size,
        )

    if process_prod:
        prod_conn = get_setting(payload["prodFileConnectionName"])
        result["prod"] = server_copy_blob_to_file_share_with_safe_rename(
            source_sas_url=source_sas_url,
            file_connection_string=prod_conn,
            share_name=payload["prodFileShare"],
            folder_path=payload["prodFolderPath"],
            inprogress_file_name=inprogress_file_name,
            final_file_name=final_file_name,
            expected_size=source_size,
        )

    result["archive"] = server_copy_blob_to_archive(
        source_sas_url=source_sas_url,
        archive_connection_string=archive_blob_conn,
        archive_container=archive_container,
        archive_blob_path=archive_blob_path,
        expected_size=source_size,
    )

    if delete_source:
        source_blob_client.delete_blob()
        result["sourceDeleted"] = True
        logging.info("Source blob deleted. jobId=%s", job_id)
    else:
        result["sourceDeleted"] = False

    result["status"] = "Succeeded"
    logging.info("Parquet lifecycle job succeeded: %s", json.dumps(result))
    return result


def server_copy_blob_to_file_share_with_safe_rename(
    source_sas_url: str,
    file_connection_string: str,
    share_name: str,
    folder_path: str,
    inprogress_file_name: str,
    final_file_name: str,
    expected_size: int,
) -> Dict[str, Any]:
    """
    Safe lifecycle for Azure File Share:
      1. Delete old INPROGRESS only.
      2. Server-side copy source blob SAS URL to INPROGRESS.
      3. Poll until INPROGRESS copy is successful and size matches.
      4. Rename INPROGRESS to final file, replacing existing final file.
         The old final is not touched until the INPROGRESS copy is complete.
    """
    share_service = ShareServiceClient.from_connection_string(file_connection_string)
    share_client = share_service.get_share_client(share_name)

    try:
        share_client.create_share()
    except ResourceExistsError:
        pass

    directory_client = get_or_create_directory(share_client, folder_path)
    inprogress_client = directory_client.get_file_client(inprogress_file_name)

    try:
        inprogress_client.delete_file()
    except ResourceNotFoundError:
        pass

    logging.info(
        "Starting server-side copy to INPROGRESS: share=%s folder=%s file=%s expected_size=%s",
        share_name,
        folder_path,
        inprogress_file_name,
        expected_size,
    )

    inprogress_client.start_copy_from_url(source_sas_url)
    wait_for_azure_file_copy_success(inprogress_client, expected_size)

    source_path_for_rename = join_path(folder_path, inprogress_file_name)
    destination_path_for_rename = join_path(folder_path, final_file_name)

    logging.info(
        "Renaming INPROGRESS to final: %s -> %s",
        source_path_for_rename,
        destination_path_for_rename,
    )

    final_client = rename_file_replace_existing(
        source_file_client=inprogress_client,
        destination_path=destination_path_for_rename,
        share_client=share_client,
    )

    final_props = final_client.get_file_properties()
    final_size = get_property_size(final_props)
    if final_size != expected_size:
        raise RuntimeError(
            f"Final file size mismatch after rename for {share_name}/{destination_path_for_rename}: "
            f"size={final_size}, expected={expected_size}"
        )

    return {
        "status": "UploadedAndRenamed",
        "share": share_name,
        "folderPath": folder_path,
        "inProgressFileName": inprogress_file_name,
        "finalFileName": final_file_name,
        "bytesCopied": final_size,
    }


def wait_for_azure_file_copy_success(file_client, expected_size: int) -> None:
    start = time.time()
    last_status = None

    while True:
        if time.time() - start > COPY_TIMEOUT_SECONDS:
            raise TimeoutError(
                f"Azure File server-side copy timed out after {COPY_TIMEOUT_SECONDS} seconds. "
                f"last_status={last_status}"
            )

        props = file_client.get_file_properties()
        status, description = get_copy_status_and_description(props)
        size = get_property_size(props)
        last_status = status

        if status in ("success", "completed") and size == expected_size:
            return

        if status in ("failed", "aborted"):
            raise RuntimeError(f"Azure File copy failed. status={status}. description={description}")

        # Some SDK versions may not expose copy status consistently after the file exists.
        # If the size is already correct and no failed status is present, treat as success.
        if status in (None, "") and size == expected_size:
            return

        logging.info(
            "Waiting for Azure File copy. status=%s size=%s expected=%s",
            status,
            size,
            expected_size,
        )
        time.sleep(COPY_POLL_SECONDS)


def rename_file_replace_existing(source_file_client, destination_path: str, share_client):
    """
    Uses Azure Files rename when available. Tries overwrite-style arguments first.
    Falls back to deleting existing final only after INPROGRESS copy is verified.
    """
    try:
        return source_file_client.rename_file(new_name=destination_path, overwrite=True)
    except TypeError:
        pass
    except Exception as ex:
        logging.warning("rename_file overwrite=True failed. Will try next style. error=%s", ex)

    try:
        return source_file_client.rename_file(new_name=destination_path, replace_if_exists=True)
    except TypeError:
        pass
    except Exception as ex:
        logging.warning("rename_file replace_if_exists=True failed. Will try delete+rename. error=%s", ex)

    # Last fallback: delete final only after the INPROGRESS copy is complete.
    final_client = get_file_client_from_path(share_client, destination_path)
    try:
        final_client.delete_file()
    except ResourceNotFoundError:
        pass

    try:
        return source_file_client.rename_file(new_name=destination_path)
    except TypeError:
        return source_file_client.rename_file(destination_path)


def server_copy_blob_to_archive(
    source_sas_url: str,
    archive_connection_string: str,
    archive_container: str,
    archive_blob_path: str,
    expected_size: int,
) -> Dict[str, Any]:
    archive_service = BlobServiceClient.from_connection_string(archive_connection_string)
    archive_container_client = archive_service.get_container_client(archive_container)

    try:
        archive_container_client.create_container()
    except ResourceExistsError:
        pass

    archive_blob_client = archive_container_client.get_blob_client(archive_blob_path)

    logging.info("Starting archive server-side copy to %s/%s", archive_container, archive_blob_path)
    archive_blob_client.start_copy_from_url(source_sas_url)
    wait_for_blob_copy_success(archive_blob_client, expected_size)

    return {
        "status": "Archived",
        "container": archive_container,
        "blobPath": archive_blob_path,
        "bytesCopied": expected_size,
    }


def wait_for_blob_copy_success(blob_client, expected_size: int) -> None:
    start = time.time()
    last_status = None

    while True:
        if time.time() - start > COPY_TIMEOUT_SECONDS:
            raise TimeoutError(
                f"Blob archive copy timed out after {COPY_TIMEOUT_SECONDS} seconds. last_status={last_status}"
            )

        props = blob_client.get_blob_properties()
        copy_props = props.copy
        status = str(copy_props.status).lower() if copy_props and copy_props.status else None
        description = copy_props.status_description if copy_props else None
        size = props.size
        last_status = status

        if status == "success" and size == expected_size:
            return

        if status in ("failed", "aborted"):
            raise RuntimeError(f"Blob archive copy failed. status={status}. description={description}")

        logging.info(
            "Waiting for Blob archive copy. status=%s size=%s expected=%s",
            status,
            size,
            expected_size,
        )
        time.sleep(COPY_POLL_SECONDS)


def build_blob_read_sas_url(
    connection_string: str,
    container_name: str,
    blob_name: str,
    expiry_hours: int,
) -> str:
    account_name = get_connection_string_part(connection_string, "AccountName")
    account_key = get_connection_string_part(connection_string, "AccountKey")

    if not account_name or not account_key:
        raise RuntimeError("Source blob connection string must contain AccountName and AccountKey to generate SAS.")

    sas = generate_blob_sas(
        account_name=account_name,
        container_name=container_name,
        blob_name=blob_name,
        account_key=account_key,
        permission=BlobSasPermissions(read=True),
        expiry=datetime.now(timezone.utc) + timedelta(hours=expiry_hours),
    )

    blob_client = get_blob_client(connection_string, container_name, blob_name)
    return f"{blob_client.url}?{sas}"


def validate_request(payload: Dict[str, Any]) -> list[str]:
    required = [
        "sourceBlobConnectionName",
        "sourceContainer",
        "sourceFolderPath",
        "sourceFileName",
        "archiveBlobConnectionName",
        "archiveContainer",
        "archiveFolderPath",
        "finalFileName",
    ]

    if to_bool(payload.get("processDev", True)):
        required.extend(["devFileConnectionName", "devFileShare", "devFolderPath"])

    if to_bool(payload.get("processProd", False)):
        required.extend(["prodFileConnectionName", "prodFileShare", "prodFolderPath"])

    return [name for name in required if payload.get(name) in (None, "")]


def get_setting(setting_name: str) -> str:
    value = os.environ.get(setting_name)
    if not value:
        raise RuntimeError(f"Function App setting not found: {setting_name}")
    return value


def get_blob_client(connection_string: str, container_name: str, blob_path: str):
    blob_service = BlobServiceClient.from_connection_string(connection_string)
    return blob_service.get_container_client(container_name).get_blob_client(blob_path)


def get_or_create_directory(share_client, folder_path: str):
    clean_path = (folder_path or "").strip("/")
    if not clean_path:
        return share_client.get_root_directory_client()

    parts = [part for part in clean_path.split("/") if part]
    current_dir = share_client.get_directory_client(parts[0])

    try:
        current_dir.create_directory()
    except ResourceExistsError:
        pass

    for part in parts[1:]:
        current_dir = current_dir.get_subdirectory_client(part)
        try:
            current_dir.create_directory()
        except ResourceExistsError:
            pass

    return current_dir


def get_file_client_from_path(share_client, file_path: str):
    clean_path = file_path.strip("/")
    parts = clean_path.split("/")
    if len(parts) == 1:
        return share_client.get_root_directory_client().get_file_client(parts[0])

    directory_path = "/".join(parts[:-1])
    file_name = parts[-1]
    return share_client.get_directory_client(directory_path).get_file_client(file_name)


def build_inprogress_name(final_file_name: str) -> str:
    if final_file_name.lower().endswith(".parquet"):
        return final_file_name[:-8] + "_INPROGRESS.parquet"
    return final_file_name + "_INPROGRESS"


def join_path(*parts: Optional[str]) -> str:
    return "/".join(str(part).strip("/") for part in parts if part is not None and str(part).strip("/"))


def get_connection_string_part(connection_string: str, key: str) -> Optional[str]:
    parts = connection_string.split(";")
    prefix = f"{key}="
    for part in parts:
        if part.startswith(prefix):
            return part[len(prefix):]
    return None


def get_property_size(props) -> int:
    if hasattr(props, "size"):
        return int(props.size)
    if hasattr(props, "content_length"):
        return int(props.content_length)
    if isinstance(props, dict):
        return int(props.get("size") or props.get("content_length") or 0)
    return 0


def get_copy_status_and_description(props):
    copy_obj = getattr(props, "copy", None)
    if copy_obj:
        status = getattr(copy_obj, "status", None)
        description = getattr(copy_obj, "status_description", None)
        return (str(status).lower() if status else None, description)

    status = getattr(props, "copy_status", None)
    description = getattr(props, "copy_status_description", None)
    if status:
        return str(status).lower(), description

    if isinstance(props, dict):
        copy_dict = props.get("copy") or {}
        status = copy_dict.get("status") or props.get("copy_status")
        description = copy_dict.get("status_description") or props.get("copy_status_description")
        return (str(status).lower() if status else None, description)

    return None, None


def to_bool(value: Any) -> bool:
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in {"true", "1", "yes", "y"}
    return bool(value)


def json_response(payload: Dict[str, Any], status_code: int) -> func.HttpResponse:
    return func.HttpResponse(
        body=json.dumps(payload),
        status_code=status_code,
        mimetype="application/json",
    )
