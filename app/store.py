"""本地目录存储：用文件系统模拟镜像仓库与 4 个节点。

目录布局::

    <data_dir>/registry/blobs/<sha256>
    <data_dir>/nodes/node-0/blobs/<sha256>
    ...

所有 blob 以内容摘要寻址；写入后重新计算 SHA-256 并核对字节数，
只有校验通过的层才算节点“持有”，可被使用或转发。
"""

from __future__ import annotations

import hashlib
import os
import re
import tempfile
from dataclasses import dataclass

from .errors import PreheatError
from .models import MAX_NODES

NODE_RE = re.compile(r"^node-[0-3]$")
#: 传输分块大小（字节）。刻意取小值，使 fail_after_bytes 的中断语义可被精确演练。
CHUNK_SIZE = 64
REGISTRY = "registry"


@dataclass(frozen=True)
class TransferResult:
    source: str
    destination: str
    digest: str
    size: int
    bytes_sent: int
    completed: bool
    interrupted: bool


class LocalStore:
    def __init__(self, data_dir: str, node_count: int = MAX_NODES):
        if not 1 <= node_count <= MAX_NODES:
            raise ValueError(f"node_count 必须在 1..{MAX_NODES} 之间")
        self.data_dir = data_dir
        self.node_count = node_count
        self.node_ids = [f"node-{i}" for i in range(node_count)]
        self.registry_dir = os.path.join(data_dir, "registry", "blobs")
        self.node_dirs = {n: os.path.join(data_dir, "nodes", n, "blobs") for n in self.node_ids}
        os.makedirs(self.registry_dir, exist_ok=True)
        for path in self.node_dirs.values():
            os.makedirs(path, exist_ok=True)

    # ---------- 路径与校验 ----------

    @staticmethod
    def _require_digest(digest: str) -> None:
        if not re.fullmatch(r"[0-9a-f]{64}", digest):
            raise PreheatError(f"非法 digest: {digest!r}")

    def require_node(self, node_id: str) -> None:
        if node_id not in self.node_dirs:
            raise PreheatError(f"未知节点 {node_id!r}，可用节点: {', '.join(self.node_ids)}")

    def _blob_path(self, holder: str, digest: str) -> str:
        self._require_digest(digest)
        if holder == REGISTRY:
            return os.path.join(self.registry_dir, digest)
        self.require_node(holder)
        return os.path.join(self.node_dirs[holder], digest)

    @staticmethod
    def sha256_file(path: str) -> str:
        h = hashlib.sha256()
        with open(path, "rb") as fh:
            for chunk in iter(lambda: fh.read(1024 * 1024), b""):
                h.update(chunk)
        return h.hexdigest()

    def verify_blob(self, holder: str, digest: str, size: int) -> tuple[bool, str | None]:
        """校验 holder 上的层是否存在、字节数与 SHA-256 均匹配。"""
        path = self._blob_path(holder, digest)
        if not os.path.isfile(path):
            return False, "层文件不存在"
        actual_size = os.path.getsize(path)
        if actual_size != size:
            return False, f"字节数不符: 期望 {size}, 实际 {actual_size}"
        actual_digest = self.sha256_file(path)
        if actual_digest != digest:
            return False, "SHA-256 校验失败"
        return True, None

    def has_valid_layer(self, holder: str, digest: str, size: int) -> bool:
        ok, _ = self.verify_blob(holder, digest, size)
        return ok

    def registry_layer_size(self, digest: str) -> int | None:
        path = self._blob_path(REGISTRY, digest)
        return os.path.getsize(path) if os.path.isfile(path) else None

    def list_validated(self, holder: str) -> set[str]:
        """列出 holder 目录里文件名本身就是合法摘要的层（内容寻址，写入时已校验）。"""
        if holder == REGISTRY:
            directory = self.registry_dir
        else:
            directory = self.node_dirs[holder]
        return {
            name
            for name in os.listdir(directory)
            if re.fullmatch(r"[0-9a-f]{64}", name)
            and os.path.isfile(os.path.join(directory, name))
        }

    def node_disk_bytes(self, node_id: str) -> int:
        """节点 blobs 目录下全部文件（含残留 .part）的字节数，用于估算可腾空间。"""
        self.require_node(node_id)
        total = 0
        for name in os.listdir(self.node_dirs[node_id]):
            path = os.path.join(self.node_dirs[node_id], name)
            if os.path.isfile(path):
                total += os.path.getsize(path)
        return total

    def blob_size(self, holder: str, digest: str) -> int | None:
        """层文件大小；不存在返回 None。"""
        path = self._blob_path(holder, digest)
        return os.path.getsize(path) if os.path.isfile(path) else None

    def delete_blob(self, holder: str, digest: str) -> int:
        """删除 holder 上的层文件，返回实际释放的字节数；文件不存在返回 0。"""
        path = self._blob_path(holder, digest)
        if not os.path.isfile(path):
            return 0
        size = os.path.getsize(path)
        os.remove(path)
        return size

    def stale_parts(self, node_id: str) -> list[str]:
        """节点上残留的 ``*.part`` 文件名（未完成传输的临时文件）。"""
        self.require_node(node_id)
        return [
            name
            for name in os.listdir(self.node_dirs[node_id])
            if name.endswith(".part")
        ]

    # ---------- 传输 ----------

    def transfer(
        self,
        source: str,
        destination: str,
        digest: str,
        size: int,
        fail_after: int | None = None,
    ) -> TransferResult:
        """从 source 向 destination 复制一个层。

        ``fail_after`` 给定时，发出这么多字节后模拟断流：目标上的半成品被丢弃，
        已发出的字节仍计入来源额度（由调用方记账）。目标已持有该层时直接短路。
        """
        if destination == REGISTRY:
            raise PreheatError("仓库只出不进，不能作为传输目标")
        self.require_node(destination)
        src_path = self._blob_path(source, digest)
        if not os.path.isfile(src_path):
            raise PreheatError(f"来源 {source} 上不存在层 {digest[:12]}…，无法传输")

        dst_path = self._blob_path(destination, digest)
        # 幂等：目标已经有完整且校验通过的层，不再消耗额度
        if self.has_valid_layer(destination, digest, size):
            return TransferResult(source, destination, digest, size, 0, True, False)

        part_path = f"{dst_path}.part"
        if os.path.exists(part_path):
            os.remove(part_path)

        bytes_sent = 0
        interrupted = False
        with open(src_path, "rb") as src, open(part_path, "wb") as dst:
            while True:
                if fail_after is not None and bytes_sent >= fail_after:
                    interrupted = True
                    break
                chunk = src.read(CHUNK_SIZE)
                if not chunk:
                    break
                if fail_after is not None and bytes_sent + len(chunk) > fail_after:
                    chunk = chunk[: max(0, fail_after - bytes_sent)]
                dst.write(chunk)
                dst.flush()
                os.fsync(dst.fileno())
                bytes_sent += len(chunk)
                if fail_after is not None and bytes_sent >= fail_after:
                    interrupted = True
                    break

        if interrupted:
            # 未收齐的层丢弃
            os.remove(part_path)
            return TransferResult(source, destination, digest, size, bytes_sent, False, True)

        # 先对临时文件做字节数 + SHA-256 校验，通过后再原子改名
        actual_size = os.path.getsize(part_path)
        if actual_size != size:
            os.remove(part_path)
            raise PreheatError(f"传输后校验失败: 字节数不符, 期望 {size}, 实际 {actual_size}")
        if self.sha256_file(part_path) != digest:
            os.remove(part_path)
            raise PreheatError("传输后校验失败: SHA-256 校验失败")
        os.replace(part_path, dst_path)
        return TransferResult(source, destination, digest, size, bytes_sent, True, False)

    # ---------- 管理 ----------

    def reset_nodes(self) -> None:
        for directory in self.node_dirs.values():
            for name in os.listdir(directory):
                os.remove(os.path.join(directory, name))

    def reset_all(self) -> None:
        self.reset_nodes()
        for name in os.listdir(self.registry_dir):
            os.remove(os.path.join(self.registry_dir, name))

    def put_registry_blob(self, digest: str, payload: bytes) -> None:
        """供样例初始化使用：写入仓库并校验。"""
        self._require_digest(digest)
        actual = hashlib.sha256(payload).hexdigest()
        if actual != digest:
            raise PreheatError("样例数据摘要不匹配，拒绝写入仓库")
        path = os.path.join(self.registry_dir, digest)
        fd, tmp = tempfile.mkstemp(dir=self.registry_dir)
        try:
            with os.fdopen(fd, "wb") as fh:
                fh.write(payload)
            os.replace(tmp, path)
        except BaseException:
            if os.path.exists(tmp):
                os.remove(tmp)
            raise
