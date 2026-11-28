# HTTP Byte-Range Origin

静态资源源站支持单个 HTTP bytes 区间，用于续传或按需读取对象片段。闭合区间、开放末尾区间和 suffix 区间都返回实际的 206 字节以及 Content-Range、Content-Length 和稳定内容 ETag。不可满足的区间返回 416 和完整长度；格式错误或多区间返回 400。If-Range 与当前 ETag 不同则忽略 Range 并返回完整表示。HEAD 返回对应状态和头，但不发响应体。

只服务进程内资源，默认仅处理单区间；没有文件系统路径解析、条件删除、压缩协商。备用镜像实例使用本地目录持久化完整副本（见下文），源站本身仍不落盘。与选择编码不同，本仓输出同一表示的字节子集。Python 3.9+，仅标准库。使用回环 HTTP 测试。运行：python3 -m unittest discover -s tests -v；python3 demo.py。

## 读窗与多区间

`RangeOrigin(address, resources, range_window=None)` 可选地启用读窗。`range_window` 是 1 到 1 MiB（1048576）的整数，单位字节，实例生命周期内固定；省略时行为与旧版完全一致：只接受一个区间，多成员请求返回 400。

启用后：

- 完整 `HEAD` 成功响应额外带 `X-Range-Window: <字节数>`，让调用方在取数前得知读窗上限。完整 GET 也带该头。
- 一个 `Range: bytes=...` 可包含 1 到 8 个逗号分隔的成员，支持闭合、开放末尾和后缀形式；成员首尾空白忽略。空成员、格式错误或超过 8 个成员返回 400。
- 合法但无交集的成员被跳过；若没有任何可返回字节，返回普通 416（`Content-Range: bytes */<长度>`，无错误标记）。
- 可返回区间按偏移排序并合并重叠或相邻部分。从最早到最晚返回字节的闭区间宽度（含空洞）超过读窗时，返回 416、`Content-Range: bytes */<长度>`、`X-Range-Error: window-exceeded` 和空响应体。
- 合并后只剩一个区间时返回普通单区间 206；有多个区间时返回 `multipart/byteranges` 206，各部分按偏移升序发送，各自带 `Content-Type` 和 `Content-Range` 且载荷为声明的原始字节。顶层带 `ETag`、`Accept-Ranges` 和准确的 `Content-Length`，不带 `Content-Range`。边界不会出现在二进制载荷中。
- HEAD 无响应体，状态、范围语义与所声明长度与 GET 对应；所有头与字节仍来自同一次请求取得的不可变快照。

```python
from range_origin import RangeOrigin
RangeOrigin(("127.0.0.1", 8080), {"/asset": ("application/octet-stream", body)},
            range_window=8)
```

## 稀疏读取接口

`sparse_reader.read_sparse(origin, path, ranges, max_gets, budget)` 用标准库通过 HTTP/1.1 稀疏读取若干字节：

- `origin` 形如 `http://host:port`；`path` 是绝对路径。
- `ranges` 是 1 到 8 个零基闭区间 `(start, end)`，返回与输入顺序一一对应的 `bytes` 列表（重复/重叠输入各有结果）。
- `max_gets` 是 1 到 8 的 GET 上限，`budget` 是 1 到 1 MiB 的总读窗预算（所有 GET 读窗宽度之和）。
- 先做一次完整 HEAD 取得长度、强 ETag 和 `X-Range-Window`；HEAD 不计入 GET 数和预算。
- 计划为若干互不重叠窗口，每个窗口两端都是所需字节，每个窗口一个 GET，实际请求的最外侧偏移与计费窗口一致，并以 HEAD 的 ETag 作 `If-Range` 校验 206。
- 存在可行计划就一定完成；不存在时抛 `BudgetError` 且不发出任何 GET。HEAD/GET 失败、200 回退、错位、缺段、截断或连接错误抛 `OriginError`，绝不返回部分结果，也不重试来增加 GET 数。所有连接与响应都会释放，失败后的独立调用仍可正常读取。资源最大 1 MiB；越界区间或非法参数抛 `ValueError`。

```python
from sparse_reader import read_sparse, BudgetError, OriginError

try:
    parts = read_sparse("http://127.0.0.1:8080", "/asset",
                        [(9, 10), (0, 1), (6, 7), (9, 10)],
                        max_gets=2, budget=7)
    # parts == [b"9A", b"01", b"67", b"9A"]
except BudgetError:
    ...  # 预算/GET/读窗无法覆盖所需字节；未发出 GET，可放宽参数重试
except OriginError:
    ...  # 源站不可达或不一致；未返回部分结果，可稍后重试
```

`BudgetError` 与 `OriginError` 都继承 `SparseReadError`；前者表示“计划不可行”（重试或放宽参数前不会读任何字节），后者表示“回源失败”（与预算无关，可独立重试）。

## 条件发布

`RangeOrigin.publish(path, mime, body, if_match=None)` 在进程内发布新版本：

- 路径最多 16 个，单个 body 最多 1 MiB；`body` 必须是 `bytes`，`mime` 必须是非空字符串。
- 成功返回 `("created", etag)`（新路径）或 `("updated", etag)`（替换）。每次成功发布都生成新的不透明强 ETag，即使字节与上一版完全相同；客户端不得依赖其生成方式。
- 条件不满足返回 `("conflict", current_etag)` 且不改变资源；路径不存在时 `current_etag` 为 `None`。
- `if_match=None` 只能创建不存在的路径；替换已有资源必须传入发布开始时的当前 ETag，值完全相等才允许写入。

## 并发一致性

服务器使用线程模型，发布与读取共享一把锁。每个资源以不可变的 `(mime, body, etag)` 元组存放，请求在锁内取出整个元组作为版本快照后再释放锁，因此一次 GET/HEAD/Range 的状态码、ETag、Content-Length、Content-Range、Content-Type 与响应体全部来自同一个完整版本，不会跨版本拼接。两个发布者持同一旧 ETag 并发替换同一路径时，恰好一个成功，其余得到 `conflict` 且不会覆盖胜者；不同路径互不影响。发布完成后的新请求立即看到新版本；已经取得快照的在途请求可以完整返回旧版本。


## 差量镜像与备用实例

`origin_mirror.py` 让一台备用实例以“最近一次成功导入的完整副本”接替读流量。源站和备用各自持有数据，交换物（清单与载荷记录）可经任意通道转交；模块只处理内存对象与本地目录，不规定传输方式。

```python
from origin_mirror import capture, MirrorOrigin, MirrorImportError

# 在源站侧：只捕获备用缺少的内容。known 可为空或来自上一次导入。
manifest, payloads = capture(origin, known_digests=set())
# manifest: {path: (mime, etag, digest, size)}，digest 为内容 SHA-256 小写十六进制
# payloads: [(digest, bytes), ...]，每个清单需要且不在 known 中的摘要恰好一条

# 备用实例：本地目录独占，空目录启动时服务空副本。
backup = MirrorOrigin(("127.0.0.1", 8081), "/var/lib/mirror", range_window=65536)
backup.serve_forever()  # 与 RangeOrigin 相同的启动/关闭方式

# 收到转交的清单与载荷后导入；失败时抛 MirrorImportError。
try:
    backup.refresh(manifest, payloads)
except MirrorImportError:
    # 旧副本与 known_digests() 保持不变；补齐内容后可用同一清单重试。
    manifest, payloads = capture(origin, backup.known_digests())
    backup.refresh(manifest, payloads)
```

- `capture(origin, known_digests)` 在返回前按同一个源站快照生成清单与全部载荷字节；返回后再发布源站不会影响本次捕获。
- 清单与已知摘要集合各最多 16 项，每份内容最多 1 MiB；超限或参数非法抛 `ValueError`。
- 内容按摘要去重：同一内容的多个路径只交付一条载荷记录；内容未变但 MIME/ETag 变更时不需要重传字节，导入后仍使用清单中的新 MIME 和 ETag。
- `refresh(manifest, payloads)` 校验清单结构、载荷是否齐全、长度与摘要；载荷必须迭代正常结束才提交。缺件、错误内容、重复载荷（同一摘要多条）或输入中断抛 `MirrorImportError`，旧副本与 `known_digests()` 不受影响，同一导入可重试；已知摘要也可在重试中再次交付。
- 提交采用新的内容目录加一次性原子替换 `CURRENT` 标记；进程在导入途中退出时，重启只会看到旧副本或完整的新副本。`MirrorOrigin` 重新打开同一目录即载入该副本。
- 成功导入后，新请求看到新副本；失败或未完成导入后，重启仍服务旧副本。已经选定副本的在途响应继续从旧快照生成完整的状态、头和正文。清单中缺席的路径返回 404，空清单提交后服务空副本。
- 导入成功后保留源站的 MIME、字节和强 ETag；GET、HEAD、Range、If-Range 与 `sparse_reader` 的读窗行为与 `RangeOrigin` 相同。

最小的一次捕获、转交、导入及失败重试见上文代码；`tests/test_origin_mirror.py` 覆盖跨进程差量导入、崩溃重启、坏载荷重试与在途 Range 响应。载荷记录数与重启后的 ETag 由测试输出显示。
