import os
import json
import base64
import logging

from google.cloud import dataform_v1beta1
from google.cloud import logging as cloud_logging
 
cloud_logging.Client().setup_logging()
logger = logging.getLogger(__name__)
 
TAG_MAP = {
    "folder_name": ["tag"],
}


PROJECT_ID = "<PROJECT_ID>"
REGION = os.getenv("DATAFORM_REGION", "<REGION>")
REPOSITORY_ID = os.getenv("DATAFORM_REPOSITORY", "<REPOSITORY_ID>")
GIT_COMMITISH = os.getenv("GIT_COMMITISH", "<GIT_COMMITISH>")
 

dataform_client = dataform_v1beta1.DataformClient()


def _extract_object_info(event) -> tuple[str | None, str | None]: 
    data_raw = event.get("data")
    if not data_raw:
        return None, None

    payload = base64.b64decode(data_raw).decode("utf-8")
    try:
        msg = json.loads(payload)
    except json.JSONDecodeError:
        logger.warning("Cannot decode Pub/Sub payload as JSON: %s", payload)
        return None, None

    bucket = msg.get("bucket")
    name = msg.get("name")
    return bucket, name


def _get_tags_for_object(object_name: str) -> list[str]:
    """Определяем, какие теги Dataform запускать для этого файла."""
    matched_tags: list[str] = []

    for prefix, tags in TAG_MAP.items():
        if object_name.startswith(prefix):
            matched_tags.extend(tags)

    # Убираем дубли на всякий случай
    return sorted(set(matched_tags))


def _create_compilation_result() -> str:
    """Создает Dataform CompilationResult из git_commitish и возвращает его name."""
    parent = dataform_client.repository_path(PROJECT_ID, REGION, REPOSITORY_ID)

    compilation_result = dataform_v1beta1.CompilationResult(
        git_commitish=GIT_COMMITISH, 
    )

    result = dataform_client.create_compilation_result(
        parent=parent,
        compilation_result=compilation_result,
    )

    logger.info("Created CompilationResult: %s", result.name)
    return result.name


def _create_workflow_invocation(compilation_result_name: str, tags: list[str]) -> str:
    """Создает Dataform WorkflowInvocation с нужными тегами."""
    parent = dataform_client.repository_path(PROJECT_ID, REGION, REPOSITORY_ID)

    invocation_config = dataform_v1beta1.InvocationConfig(
        included_tags=tags,
        transitive_dependencies_included=True,    
        transitive_dependents_included=False,     
    )

    workflow_invocation = dataform_v1beta1.WorkflowInvocation(
        compilation_result=compilation_result_name,
        invocation_config=invocation_config,
    )

    result = dataform_client.create_workflow_invocation(
        parent=parent,
        workflow_invocation=workflow_invocation,
    )

    logger.info("Created WorkflowInvocation: %s", result.name)
    return result.name


def trigger_dataform_from_gcs(event, context):
    """
    Pub/Sub-триггер от GCS (OBJECT_FINALIZE). 
    """
    bucket, name = _extract_object_info(event)

    if not bucket or not name:
        logger.warning("No bucket/name in event, skip.")
        return
 
    if bucket != "<bucket_name>":
        logger.info("Bucket %s is not bucket_name_gcs, skip.", bucket)
        return

    logger.info("New object: gs://%s/%s", bucket, name)

    tags = _get_tags_for_object(name)
    if not tags:
        logger.info("No TAG_MAP match for object %s, skip Dataform.", name)
        return

    logger.info("Matched tags for %s: %s", name, tags)
	 
    if "/archive/" in name:
        logger.info("Archive file, skip: %s", name)
        return
 
    if "/daily_update/" not in name:
        logger.info("Not daily_update, skip: %s", name)
        return
      try:
        compilation_result_name = _create_compilation_result()
        wf_name = _create_workflow_invocation(compilation_result_name, tags)
        logger.info("Triggered Dataform workflow: %s", wf_name)
    except Exception as e:
        logger.exception("Failed to trigger Dataform workflow: %s", e)
        raise
