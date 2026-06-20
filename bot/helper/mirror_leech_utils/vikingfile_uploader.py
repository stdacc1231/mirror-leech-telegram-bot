from asyncio import CancelledError
from logging import getLogger
from os import path as ospath, walk
from time import time

from aiofiles import open as aiopen
from aiofiles.os import path as aiopath
from httpx import AsyncClient, HTTPError, Limits, Timeout

from ...core.config_manager import Config
from ..ext_utils.bot_utils import sync_to_async

LOGGER = getLogger(__name__)

_GET_UPLOAD_URL = "https://vikingfile.com/api/get-upload-url"
_COMPLETE_UPLOAD_URL = "https://vikingfile.com/api/complete-upload"
_UPLOAD_CHUNK = 8 * 1024 * 1024
_HTTP_TIMEOUT = Timeout(connect=30.0, read=600.0, write=600.0, pool=30.0)


class VikingFileUploader:
    def __init__(self, listener, path):
        self._listener = listener
        self._path = path
        self._user_hash = (Config.VIKINGFILE_USER_HASH or "").strip()
        self._path_dir = (Config.VIKINGFILE_PATH or "").strip()
        self._path_public_share = (Config.VIKINGFILE_PATH_PUBLIC_SHARE or "").strip()
        self._processed_bytes = 0
        self._start_time = time()

    @property
    def processed_bytes(self):
        return self._processed_bytes

    @property
    def speed(self):
        try:
            return self._processed_bytes / (time() - self._start_time)
        except Exception:
            return 0

    async def _iter_part(self, fh, remaining):
        while remaining > 0:
            if self._listener.is_cancelled:
                raise CancelledError()
            chunk = await fh.read(min(_UPLOAD_CHUNK, remaining))
            if not chunk:
                break
            remaining -= len(chunk)
            self._processed_bytes += len(chunk)
            yield chunk

    async def _get_upload_data(self, client, file_size):
        response = await client.post(_GET_UPLOAD_URL, data={"size": str(file_size)})
        if response.status_code != 200:
            raise RuntimeError(
                f"VikingFile upload URL lookup failed [{response.status_code}]: "
                f"{response.text[:200]}"
            )
        try:
            payload = response.json()
        except ValueError as exc:
            raise RuntimeError(
                f"VikingFile returned non-JSON upload URL response: {response.text[:200]}"
            ) from exc
        for key in ("uploadId", "key", "partSize", "numberParts", "urls"):
            if key not in payload:
                raise RuntimeError(f"VikingFile upload URL response missing {key}")
        return payload

    async def _upload_one(self, client, file_path):
        if self._listener.is_cancelled:
            raise CancelledError()
        file_name = ospath.basename(file_path)
        file_size = await aiopath.getsize(file_path)
        upload_data = await self._get_upload_data(client, file_size)
        part_size = int(upload_data["partSize"])
        urls = upload_data["urls"]
        parts = []

        LOGGER.info(f"Uploading to VikingFile: {file_path}")
        async with aiopen(file_path, "rb") as fh:
            for index, url in enumerate(urls, start=1):
                remaining = min(part_size, file_size - ((index - 1) * part_size))
                response = await client.put(
                    url,
                    content=self._iter_part(fh, remaining),
                    headers={"Content-Length": str(remaining)},
                )
                if response.status_code not in (200, 201, 204):
                    raise RuntimeError(
                        f"VikingFile part upload failed [{response.status_code}]: "
                        f"{response.text[:200]}"
                    )
                etag = (response.headers.get("etag") or "").strip('"')
                if not etag:
                    raise RuntimeError("VikingFile part upload response missing ETag")
                parts.append({"PartNumber": index, "ETag": etag})

        data = {
            "key": upload_data["key"],
            "uploadId": upload_data["uploadId"],
            "name": file_name,
            "user": self._user_hash,
        }
        if self._path_dir:
            data["path"] = self._path_dir
        if self._path_public_share:
            data["pathPublicShare"] = self._path_public_share
        for i, part in enumerate(parts):
            data[f"parts[{i}][PartNumber]"] = str(part["PartNumber"])
            data[f"parts[{i}][ETag]"] = part["ETag"]

        response = await client.post(_COMPLETE_UPLOAD_URL, data=data)
        if response.status_code != 200:
            raise RuntimeError(
                f"VikingFile complete upload failed [{response.status_code}]: "
                f"{response.text[:200]}"
            )
        try:
            payload = response.json()
        except ValueError as exc:
            raise RuntimeError(
                f"VikingFile returned non-JSON complete response: {response.text[:200]}"
            ) from exc
        link = (payload.get("url") or "").strip()
        if not link:
            raise RuntimeError(f"VikingFile complete response missing url: {payload}")
        return link

    async def upload(self):
        files = []
        corrupted = 0
        error = ""
        files_dict = {}
        first_link = None
        if await aiopath.isfile(self._path):
            files.append(self._path)
        else:
            walk_data = await sync_to_async(lambda: list(walk(self._path)))
            for root, _, names in walk_data:
                for name in sorted(names):
                    candidate = ospath.join(root, name)
                    if await aiopath.isfile(candidate):
                        files.append(candidate)
        if not files:
            await self._listener.on_upload_error(
                "VikingFile: no files were found to upload"
            )
            return
        total_files = len(files)
        try:
            async with AsyncClient(
                timeout=_HTTP_TIMEOUT,
                limits=Limits(max_connections=4, max_keepalive_connections=2),
            ) as client:
                for file_path in files:
                    try:
                        link = await self._upload_one(client, file_path)
                    except (HTTPError, RuntimeError) as exc:
                        LOGGER.error(
                            f"VikingFile Upload Error: {exc} - File Path: {file_path}"
                        )
                        error = str(exc)
                        corrupted += 1
                        continue
                    except CancelledError:
                        return
                    if self._listener.is_cancelled:
                        return
                    first_link = first_link or link
                    if self._listener.files_links:
                        files_dict[link] = ospath.basename(file_path)
        except Exception as exc:
            LOGGER.error(f"VikingFile session error: {exc}")
            await self._listener.on_upload_error(f"VikingFile: {exc}")
            return

        if total_files <= corrupted:
            await self._listener.on_upload_error(
                f"Files Corrupted or unable to upload. {error or 'Check logs!'}"
            )
            return
        if self._listener.is_cancelled:
            return
        LOGGER.info(
            f"Uploaded To VikingFile: {self._listener.name} - {total_files - corrupted} files"
        )
        await self._listener.on_upload_complete(
            first_link, files_dict, total_files, corrupted
        )

    async def cancel_task(self):
        self._listener.is_cancelled = True
        LOGGER.info(f"Cancelling Upload: {self._listener.name}")
        await self._listener.on_upload_error("your upload has been stopped!")
