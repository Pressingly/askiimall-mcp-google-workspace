"""
AS-678: Drive files and Chat attachments that are not text come back as MCP
`resource` blocks (EmbeddedResource with BlobResourceContents).

The tools run through a real in-memory FastMCP client, so the result is the
CallToolResult that an MCP client gets. Only Google is fake: the auth step
returns a fake service, and the media download writes fixed bytes.

Run: uv run --with pytest pytest tests
"""

import asyncio
import base64
import json
from urllib.parse import unquote

import pytest
from fastmcp import Client

import auth.service_decorator as service_decorator
import core.utils as core_utils
import gchat.chat_tools  # noqa: F401  (registers the Chat tools)
import gdrive.drive_tools  # noqa: F401  (registers the Drive tools)
from core.server import server

PDF_BYTES = b"%PDF-1.7\n%\xe2\xe3\xcf\xd3\n" + bytes(range(256)) * 4
PNG_BYTES = b"\x89PNG\r\n\x1a\n" + bytes(range(256)) * 2


class FakeRequest:
    """Stands for a googleapiclient media request. `payload` is the file body."""

    def __init__(self, payload: bytes):
        self.payload = payload


class FakeCall:
    def __init__(self, value):
        self._value = value

    def execute(self):
        return self._value


class FakeDriveFiles:
    def __init__(self, metadata: dict, payload: bytes):
        self.metadata = metadata
        self.payload = payload
        self.exported_as = None

    def get(self, **kwargs):
        return FakeCall(self.metadata)

    def get_media(self, fileId):
        return FakeRequest(self.payload)

    def export_media(self, fileId, mimeType):
        self.exported_as = mimeType
        return FakeRequest(self.payload)


class FakeDriveService:
    def __init__(self, metadata: dict, payload: bytes):
        self._files = FakeDriveFiles(metadata, payload)

    def files(self):
        return self._files


class FakeChatMessages:
    def __init__(self, message: dict):
        self.message = message
        self.requested = None

    def get(self, name):
        self.requested = name
        return FakeCall(self.message)


class FakeChatMedia:
    def __init__(self, payloads: dict):
        self.payloads = payloads
        self.requested = None

    def download_media(self, resourceName):
        self.requested = resourceName
        return FakeRequest(self.payloads[resourceName])


class FakeChatService:
    def __init__(self, message: dict, payloads: dict):
        self._messages = FakeChatMessages(message)
        self._media = FakeChatMedia(payloads)

    def spaces(self):
        return self

    def messages(self):
        return self._messages

    def media(self):
        return self._media


@pytest.fixture
def fake_google(monkeypatch):
    """Replace auth and media download. Returns a dict: service name -> fake service."""
    services: dict = {}

    async def fake_authenticate(use_oauth21, service_name, *args, **kwargs):
        return services[service_name], "user@example.com"

    async def fake_download(request_obj, fh, max_bytes=core_utils.MAX_DOWNLOAD_BYTES):
        fh.write(request_obj.payload)
        if fh.tell() > max_bytes:
            raise core_utils.FileTooLargeError(fh.tell(), max_bytes)
        return fh.tell()

    monkeypatch.setattr(service_decorator, "_authenticate_service", fake_authenticate)
    monkeypatch.setattr(core_utils, "download_drive_media", fake_download)
    return services


def call_tool(name: str, arguments: dict):
    async def run():
        async with Client(server) as client:
            return await client.call_tool(name, arguments, raise_on_error=False)

    return asyncio.run(run())


def assert_blob_block(result, expected_name: str, expected_mime: str, expected_bytes: bytes):
    assert not result.is_error, result.content
    assert len(result.content) == 1
    # The file goes only in the resource block, not again as structuredContent.
    assert result.structured_content is None
    block = result.content[0]
    assert block.type == "resource"
    resource = block.resource
    assert unquote(str(resource.uri).rsplit("/", 1)[-1]) == expected_name
    assert resource.mimeType == expected_mime
    assert base64.b64decode(resource.blob) == expected_bytes


# --- Google Drive -----------------------------------------------------------


def drive_metadata(name: str, mime_type: str, size: int) -> dict:
    return {"id": "F1", "name": name, "mimeType": mime_type, "size": str(size), "webViewLink": "https://drive/F1"}


def test_drive_pdf_returns_resource_block(fake_google):
    fake_google["drive"] = FakeDriveService(drive_metadata("Q3 report.pdf", "application/pdf", len(PDF_BYTES)), PDF_BYTES)

    result = call_tool("get_drive_file_content", {"user_google_email": "user@example.com", "file_id": "F1"})

    assert_blob_block(result, "Q3 report.pdf", "application/pdf", PDF_BYTES)
    assert str(result.content[0].resource.uri) == "gdrive://F1/Q3%20report.pdf"


def test_drive_image_returns_resource_block(fake_google):
    fake_google["drive"] = FakeDriveService(drive_metadata("c8-cut.png", "image/png", len(PNG_BYTES)), PNG_BYTES)

    result = call_tool("get_drive_file_content", {"user_google_email": "user@example.com", "file_id": "F1"})

    assert_blob_block(result, "c8-cut.png", "image/png", PNG_BYTES)


def test_drive_text_file_keeps_json_text(fake_google):
    fake_google["drive"] = FakeDriveService(drive_metadata("notes.txt", "text/plain", 11), b"hello world")

    result = call_tool("get_drive_file_content", {"user_google_email": "user@example.com", "file_id": "F1"})

    assert not result.is_error
    assert [block.type for block in result.content] == ["text"]
    body = json.loads(result.content[0].text)
    assert body["success"] is True
    assert body["data"]["content"] == "hello world"
    assert body["data"]["file"]["name"] == "notes.txt"


def test_drive_google_doc_keeps_exported_text(fake_google):
    service = FakeDriveService(drive_metadata("Plan", "application/vnd.google-apps.document", 0), b"Plan text")
    fake_google["drive"] = service

    result = call_tool("get_drive_file_content", {"user_google_email": "user@example.com", "file_id": "F1"})

    assert json.loads(result.content[0].text)["data"]["content"] == "Plan text"
    assert service.files().exported_as == "text/plain"


def test_drive_file_over_resource_limit_is_an_error(fake_google, monkeypatch):
    monkeypatch.setattr(core_utils, "MAX_RESOURCE_BYTES", 100)
    fake_google["drive"] = FakeDriveService(drive_metadata("big.pdf", "application/pdf", len(PDF_BYTES)), PDF_BYTES)

    result = call_tool("get_drive_file_content", {"user_google_email": "user@example.com", "file_id": "F1"})

    assert result.is_error
    assert "too large" in result.content[0].text


# --- Google Chat ------------------------------------------------------------

ATTACHMENT = "spaces/S/messages/M/attachments/A"


def chat_message(attachments: list) -> dict:
    return {"name": "spaces/S/messages/M", "attachment": attachments}


def test_chat_uploaded_attachment_returns_resource_block(fake_google):
    service = FakeChatService(
        chat_message([
            {
                "name": ATTACHMENT,
                "contentName": "Q3 report.pdf",
                "contentType": "application/pdf",
                "source": "UPLOADED_CONTENT",
                "attachmentDataRef": {"resourceName": "MEDIA-REF-1"},
            }
        ]),
        {"MEDIA-REF-1": PDF_BYTES},
    )
    fake_google["chat"] = service

    result = call_tool("get_chat_attachment", {"user_google_email": "user@example.com", "attachment_name": ATTACHMENT})

    assert_blob_block(result, "Q3 report.pdf", "application/pdf", PDF_BYTES)
    assert str(result.content[0].resource.uri) == f"gchat://{ATTACHMENT}/Q3%20report.pdf"
    assert service.messages().requested == "spaces/S/messages/M"
    assert service.media().requested == "MEDIA-REF-1"


def test_chat_drive_attachment_points_to_drive_tool(fake_google):
    fake_google["chat"] = FakeChatService(
        chat_message([
            {
                "name": ATTACHMENT,
                "contentName": "Plan",
                "contentType": "application/vnd.google-apps.document",
                "source": "DRIVE_FILE",
                "driveDataRef": {"driveFileId": "DRIVE-ID-9"},
            }
        ]),
        {},
    )

    result = call_tool("get_chat_attachment", {"user_google_email": "user@example.com", "attachment_name": ATTACHMENT})

    assert result.is_error
    assert "get_drive_file_content" in result.content[0].text
    assert "DRIVE-ID-9" in result.content[0].text


def test_chat_unknown_attachment_is_an_error(fake_google):
    fake_google["chat"] = FakeChatService(chat_message([]), {})

    result = call_tool("get_chat_attachment", {"user_google_email": "user@example.com", "attachment_name": ATTACHMENT})

    assert result.is_error
    assert ATTACHMENT in result.content[0].text


def test_resource_tools_are_read_only_and_publish_no_output_schema():
    async def run():
        async with Client(server) as client:
            return {tool.name: tool for tool in await client.list_tools()}

    tools = asyncio.run(run())
    for name in ("get_drive_file_content", "get_chat_attachment"):
        assert tools[name].annotations.readOnlyHint is True
        assert tools[name].annotations.destructiveHint is False
        # A blob result has no structuredContent, so no outputSchema may be declared.
        assert tools[name].outputSchema is None
