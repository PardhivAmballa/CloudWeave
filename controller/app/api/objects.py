"""Client-facing object endpoints. Route handlers delegate to services."""
import json
import logging
import os
import unicodedata
import urllib.parse
from fastapi import APIRouter, Depends, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import Response, StreamingResponse
from sqlalchemy.orm import Session

from app.api.deps import get_control_plane, get_current_user
from app.cluster.consensus import ControlPlaneCoordinator
from app.db.models import User
from app.db.session import get_db
from app.schemas.metadata import MetadataPatchRequest, ObjectMetadataOut
from app.schemas.objects import ObjectListOut, ObjectOut
from app.services.auth_service import AuthService
from app.services.metadata_service import MetadataService
from app.services.object_service import ObjectService
from shared.constants import ROLE_ADMIN

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/api/v1/objects", tags=["objects"])


def _format_content_disposition(name: str) -> str:
    """Format RFC 6266 / RFC 5987 Content-Disposition header with safe ASCII fallback."""
    base, ext = os.path.splitext(name)
    ascii_base = "".join(
        c if c.isalnum() or c in "-_ " else "_"
        for c in unicodedata.normalize("NFKD", base).encode("ascii", "ignore").decode("ascii")
    ).strip()
    ascii_ext = "".join(c if c.isalnum() else "" for c in ext.lstrip(".")).strip()
    fallback = f"{ascii_base or 'download'}.{ascii_ext}" if ascii_ext else (ascii_base or "download")
    quoted_utf8 = urllib.parse.quote(name, encoding="utf-8")
    return f'attachment; filename="{fallback}"; filename*=UTF-8\'\'{quoted_utf8}'


@router.post("", response_model=ObjectOut, status_code=201)
def upload_object(
    response: Response,
    file: UploadFile = File(...),
    metadata: str | None = Form(default=None),
    duplicate_action: str | None = Form(default=None),
    name_conflict_action: str | None = Form(default=None),
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
    control_plane: ControlPlaneCoordinator = Depends(get_control_plane),
):
    custom_metadata = {}
    if metadata:
        try:
            parsed = json.loads(metadata)
            if not isinstance(parsed, dict):
                raise HTTPException(status_code=400, detail="metadata must be a JSON object")
            custom_metadata = parsed
        except json.JSONDecodeError as e:
            raise HTTPException(status_code=400, detail=f"Invalid JSON in metadata: {e}")

    service = ObjectService(db, control_plane=control_plane)
    obj = service.upload(
        name=file.filename or "unnamed",
        content_type=file.content_type,
        stream=file.file,
        custom_metadata=custom_metadata,
        owner_id=current_user.id,
        duplicate_action=duplicate_action,
        name_conflict_action=name_conflict_action,
    )
    if service.upload_skipped:
        response.status_code = 200
        response.headers["X-Upload-Skipped"] = "duplicate-content"
    return obj


@router.get("", response_model=ObjectListOut)
def list_objects(
    offset: int = Query(default=0, ge=0, description="Pagination offset"),
    limit: int = Query(default=100, ge=1, le=1000, description="Pagination limit"),
    mine: bool = Query(default=False, description="List only objects owned by current user"),
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    owner_filter = None if (current_user.role == ROLE_ADMIN and not mine) else current_user.id
    items, total = ObjectService(db).list(offset, limit, owner_id=owner_filter)
    return ObjectListOut(
        items=[ObjectOut.model_validate(item) for item in items],
        total=total,
    )


@router.get("/{object_id}")
def download_object(
    object_id: str,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
    control_plane: ControlPlaneCoordinator = Depends(get_control_plane),
):
    service = ObjectService(db, control_plane=control_plane)
    obj = service.get(object_id)
    AuthService.ensure_object_access(current_user, obj)
    obj, data_iter = service.download(object_id)
    return StreamingResponse(
        data_iter,
        media_type=obj.content_type or "application/octet-stream",
        headers={"Content-Disposition": _format_content_disposition(obj.name)},
    )


@router.get("/{object_id}/metadata", response_model=ObjectMetadataOut)
def get_object_metadata(
    object_id: str,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
):
    obj = MetadataService(db).get_object_metadata(object_id)
    AuthService.ensure_object_access(current_user, obj)
    return obj


@router.patch("/{object_id}/metadata", response_model=ObjectMetadataOut)
def patch_object_metadata(
    object_id: str,
    body: MetadataPatchRequest,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
    control_plane: ControlPlaneCoordinator = Depends(get_control_plane),
):
    meta_service = MetadataService(db, control_plane=control_plane)
    obj = meta_service.get_object_metadata(object_id)
    AuthService.ensure_object_access(current_user, obj)
    return meta_service.patch_custom_metadata(object_id, body.custom_metadata)


@router.delete("/{object_id}", status_code=204)
def delete_object(
    object_id: str,
    current_user: User = Depends(get_current_user),
    db: Session = Depends(get_db),
    control_plane: ControlPlaneCoordinator = Depends(get_control_plane),
):
    service = ObjectService(db, control_plane=control_plane)
    obj = service.get(object_id)
    AuthService.ensure_object_access(current_user, obj)
    service.delete(object_id)
    return Response(status_code=204)
