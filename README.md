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

## 切流网关与旧源站排空

`origin_gateway.OriginGateway(address, primary, candidate, checks)` 用一个稳定 HTTP 入口同时接两个独立源站 A=`primary`、B=`candidate`，两者都是 `(host, port)`。切流前所有普通 GET/HEAD 都走 A；`promote()` 串行探测 B 并**一次**把普通流量切到 B，之后（包括切流前已打开的 HTTP/1.1 长连接上的后续请求）都选 B。`checks` 为 1–4 条 `(path, etag, total, start, expected_bytes)`：`promote()` 从 B 的真实地址用 `Range` + `If-Range` 探测，每项必须返回单区间 `206` 且 ETag、`Content-Range`（含总长）、`Content-Length` 与完整字节都吻合。失败返回 `"probe-failed"` 且流量仍走 A，可重试；成功后返回 `"promoted"`，重复调用返回 `"already-promoted"` 且不再探测。

```python
import threading
from origin_gateway import OriginGateway
from range_origin import RangeOrigin

body = b"v2-release-bytes"
a = RangeOrigin(("127.0.0.1", 8080), {"/check": ("text/plain", body),
                                       "/pkg": ("application/octet-stream", body)})
b = RangeOrigin(("127.0.0.1", 8081), {"/check": ("text/plain", body),
                                       "/pkg": ("application/octet-stream", body)})
a_worker = threading.Thread(target=a.serve_forever); a_worker.start()
b_worker = threading.Thread(target=b.serve_forever); b_worker.start()

a_etag = a.resources["/check"][2]
gateway = OriginGateway(
    ("127.0.0.1", 8082), ("127.0.0.1", 8080), ("127.0.0.1", 8081),
    [("/check", b.resources["/check"][2], len(body), 0, body)])
gw_worker = threading.Thread(target=gateway.serve_forever); gw_worker.start()

try:
    # B 未就绪时会得到 "probe-failed"；普通请求仍从 A 完成，可稍后重试。
    while gateway.promote() == "probe-failed":
        print("B 未通过探测，稍后重试；流量仍在 A")
        break

    if gateway.promote() == "promoted" or gateway.old_status() in ("draining", "drained"):
        # 切流后旧源站开始排空；等 old_status() == "drained" 再关 A。
        while gateway.old_status() == "draining":
            pass  # 生产环境应带退避/日志，避免忙等
        print("A 已排空，可以安全关停旧源站")
finally:
    gateway.shutdown(); gw_worker.join()
    b.shutdown(); b_worker.join()
    a.shutdown(); a_worker.join()
    gateway.server_close(); a.server_close(); b.server_close()
```

排空语义：从网关选定 A 起，到该上游交换结束、连接释放为止都算 A 在途。切流前 `old_status()` 为 `"active"`；切流后有 A 在途返回 `"draining"`，无在途返回 `"drained"`。看到 `"drained"` 即可关停 A。

透明续接只针对一种中断：分配给 A 的 GET 已收到合法的单区间 `206`，带强 ETag、`Content-Range: bytes L-R/N`，声明长度 `R-L+1`，A 实际只交付前 `k` 个字节（`0 < k < R-L+1`）后提前结束或读取失败。若网关此时已切流，会在 B 上做**恰好一次**补读：同一路径、`Range: bytes=L+k-R`、`If-Range` 取 A 的 ETag；B 必须返回相同强 ETag、同样总长 N、正好缺失的单区间及声明长度并完整交付。成功时客户端收到原 `206` 的状态、范围、长度、类型和 ETag，正文为 A 前缀接 B 余下字节，客户端无需重发。未切流时的普通流量失败绝不向 B 补读；补读若得到完整 200、不同 ETag、错位区间、错误总长或不完整字节，网关不会交付拼接好的完整响应：尚未发送原响应头时返回 502，已发送时关闭下游连接让客户端看到明确截断。完整 200、HEAD、多区间、尚无正文的失败以及切流后直接发往 B 的请求都不补读。

所有探测、转发和补读都有有限的上游连接与读取超时；单个上游正文超过 2 MiB 视为失败。`tests/test_origin_gateway.py` 覆盖探测失败重试、同连接切流、`GET`/`HEAD`/multipart/If-Range 转发、稀疏读取经网关回源、A 截断后在 B 补读及 `drained` 时机，以及补读不兼容时拒绝拼接。

## 共享区间缓存

`range_cache.RangeCache(address, upstream, cache_bytes, max_age, *, clock=time.monotonic)` 在单个源站（或镜像）前放一个进程内共享缓存，让多个构建代理复用同一段已验证字节，不再各自重复回源。`upstream` 是 `(host, port)`；`cache_bytes` 是 1 到 1 MiB 的共享容量；`max_age` 是 1 到 300 秒的本地记录保鲜期；`clock` 可注入单调秒时钟。非法配置抛 `ValueError`。启动与关闭方式与 `RangeOrigin` 相同；缓存只在当前进程内，重启后为空。

- 每个普通 GET/HEAD 先以 identity 编码回源做一次完整 HEAD：合法 200 的强 ETag、总长、类型成为本次选择的版本，`X-Range-Window` 缺省按 1 MiB。HEAD 观察按发出顺序生效且不等待在途填充；版本变化立即撤下旧共享字节，确认 404 撤下记录并返回 404，HEAD 校验失败则本次请求失败且不续期。
- 普通 GET 先取所选版本的已验证覆盖，缺失部分才回源：每个填充 GET 是一个带 `If-Range` 的闭区间，宽度不超过本次读窗与 `cache_bytes` 的较小者；同一请求的填充按起点升序逐个进行。同路径同版本上同一偏移不会被两个在途填充重复索取，重叠请求共享填充结果（失败同样传播且不重试），待完成的填充不阻塞只需要其他字节的请求。填充只在 206、ETag、总长、类型、区间、声明长度与收齐正文全部吻合时才入库；完整 200、错位、元数据不符、短读或传输故障都使该填充失败且前缀不可复用。旧版本在途填充可交付给已选该版本的请求，但不再进入共享覆盖。
- 容量按当前可供新请求复用的已验证位置计费（同一位置只计一次）；每次有效的当前版本填充都会让新字节可复用，总量超限才按实现选择的顺序逐出。大于容量的对象或区间仍正常读取——请求已承诺使用的片段被逐出后仍可用。无法交付完整响应时，在发送成功响应头前返回空 502 和 `X-Cache-Error: upstream-failure`。
- 带 `Cache-Control: only-if-cached` 的请求全程不访问源站：只用最近一次成功 HEAD 确认且距确认不足 `max_age` 的记录，先解析 `Range`/`If-Range` 再检查实际要交付的字节是否都在共享覆盖内。缺记录或缺字节返回空 504 `cache-miss`，记录过期返回空 504 `cache-stale`；本地请求不续期、不等待在途填充。仅有元数据即可回答本地 HEAD。
- 缓存入口支持完整 GET、HEAD 和单个 bytes 区间（闭合、开放末尾、后缀），400/404/416 优先顺序与源站一致；完整 200（含 HEAD）带 `X-Range-Window: 1048576`，现有 `read_sparse` 可直接经此入口工作。`cache_info()` 返回同一时刻的 `resident_bytes`（可复用正文字节数）与 `waiting_gets`（正在等待共享填充的在线 GET 数）。

```python
import threading
from http.client import HTTPConnection

from range_cache import RangeCache
from range_origin import RangeOrigin

origin = RangeOrigin(("127.0.0.1", 8080),
                     {"/asset": ("application/octet-stream", b"0123456789")},
                     range_window=4)
now = [1000.0]  # 可注入时钟；生产用默认 time.monotonic
cache = RangeCache(("127.0.0.1", 8081), ("127.0.0.1", 8080),
                   cache_bytes=64, max_age=5, clock=lambda: now[0])
for server in (origin, cache):
    threading.Thread(target=server.serve_forever, daemon=True).start()

def get(path, **headers):
    conn = HTTPConnection("127.0.0.1", 8081, timeout=5)
    conn.request("GET", path, headers=headers)
    resp = conn.getresponse()
    result = (resp.status, resp.getheader("X-Cache-Error"), resp.read())
    conn.close()
    return result

# 普通读取：先回源 HEAD 校验，再按缺失区间填充，206 与源站同版本字节。
assert get("/asset", Range="bytes=2-5") == (206, None, b"2345")

# 仅本地读取：命中共享覆盖，全程不访问源站。
assert get("/asset", Range="bytes=2-5",
           **{"Cache-Control": "only-if-cached"}) == (206, None, b"2345")

# 仅本地读取缺字节：空 504 + X-Cache-Error: cache-miss。
assert get("/asset", Range="bytes=6-9",
           **{"Cache-Control": "only-if-cached"}) == (504, "cache-miss", b"")

# 记录超过 max_age：空 504 + X-Cache-Error: cache-stale。
now[0] += 10
assert get("/asset", Range="bytes=2-5",
           **{"Cache-Control": "only-if-cached"}) == (504, "cache-stale", b"")

# 源站不可用时的普通读取：空 502 + X-Cache-Error: upstream-failure。
origin.shutdown()
assert get("/asset", Range="bytes=6-9") == (502, "upstream-failure", b"")

cache.shutdown()
cache.server_close()
origin.server_close()
```

`tests/test_range_cache.py` 用真实回环连接与确定性事件覆盖：填充后仅本地读的命中/缺字节/过期边界与零回源、截断填充后的 502 与按缺口重读、容量逐出与 `cache_info()`、并发共享填充与版本切换中新旧请求各自的 ETag 和字节、共享填充失败传播以及部分重叠去重。

## 断点续传的构建产物下载器

构建代理把源站产物下载到本地后，下一次构建直接打开固定产物路径。`artifact_downloader.download_artifact(origin, path, manifest, dst, work_dir, *, max_gets, budget, on_checkpoint=None)` 在下载、校验和恢复期间始终让旧的 `dst` 可读，把已验证的块逐块落盘以便跨进程续传，并在整份文件通过清单校验后才用一次原子替换安装。

```python
import hashlib
import os
import tempfile
import threading

from artifact_downloader import DownloadError, download_artifact
from range_origin import RangeOrigin

body = b"AAAABBBBCCCCDDDDEE"
block_size = 4

# 清单由构建发布方经可信渠道提供：强 ETag、总长、块长和每块 SHA-256。
manifest = {
    "etag": '"release-7f3a"', "size": len(body), "block_size": block_size,
    "blocks": [hashlib.sha256(body[o:o + block_size]).hexdigest()
               for o in range(0, len(body), block_size)],
}

server = RangeOrigin(("127.0.0.1", 0), {"/artifact": ("application/octet-stream", body)},
                     range_window=10)
threading.Thread(target=server.serve_forever, daemon=True).start()
root = tempfile.mkdtemp()
dst = os.path.join(root, "artifact.bin")        # 旧构建产物，开始时可以不存在
work = os.path.join(root, "work")
os.makedirs(work)
host, port = server.server_address

try:
    for attempt in range(10):                    # 生产环境应带退避与日志
        try:
            status, verified = download_artifact(
                f"http://{host}:{port}", "/artifact", manifest, dst, work,
                max_gets=2, budget=10,           # 本次运行的回源额度
                on_checkpoint=lambda kind, i: print(kind, i))
        except DownloadError as exc:
            if exc.reason in ("upstream", "block-digest", "origin-version"):
                print("可重试的失败：", exc.reason)
                continue                         # 同一入口与 work_dir 继续
            raise                                # local-io / work-identity 需人工处理
        print("status:", status, "verified:", verified)
        if status == "installed":
            assert open(dst, "rb").read() == body   # 此后可安全使用新文件
            break
        # "partial"：本次只收下了部分块，再调用一次继续；
        # "deferred"：本次额度收不下任何新块，下次放宽 budget/max_gets。
finally:
    server.shutdown(); server.server_close()
```

- `origin` 是 `http://host[:port]`，`path` 是绝对 HTTP 路径；`dst` 接受字符串或 `Path`，可不存在或已有旧文件。`work_dir` 必须是一个已存在的私有目录（与 `dst` 同一文件系统、且在 `dst` 之外），其身份绑定 `path`、完整清单和 `dst` 的绝对路径。同一个 `work_dir` 的调用应串行；来自不同进程也可以交替进行。
- `size` 为 1 到 1 MiB，`block_size` 为 1 到 64 KiB，块数最多 16，`max_gets` 为 1 到 16，`budget` 为 1 到 1 MiB；其余参数非法抛 `ValueError`。
- 返回 `(status, verified_blocks)`。`verified_blocks` 是调用结束时已按块摘要验实、可供安装或后续调用使用的块号升序列表。`installed` 表示 `dst` 已是清单描述的完整文件；`partial` 表示本次收下了新块但仍有缺块；`deferred` 表示按本次额度收不下任何新块（`verified_blocks` 只含原有进度）。
- 每次续传先以清单复验工作目录中的实际块字节。标记存在但短少或摘要失配的块视为缺块，其他正确的块仍可用。全部块已齐时直接安装，全程不发 HEAD/GET；`dst` 已通过清单校验时直接返回 `installed`。

### 何时使用新文件

只有完整文件通过清单全部校验后，才以一次 `os.replace` 原子替换 `dst`。因此任意时刻 `dst` 只会是旧文件或完整的新文件；安装前退出或本地 I/O 失败时旧 `dst` 仍完整可读。`installed` 或新进程再次以同一入口调用得到 `installed` 时，即可安全打开 `dst`。安装成功会清理本任务的元数据和暂存块。

### 失败与续传

`DownloadError.reason` 是一组固定字符串：

- `origin-version`：HEAD 404，或信息完整但强 ETag/长度与清单不符。此时不发 GET，已验证的工作状态保留；换用清单对应的版本或地址后重试。
- `upstream`：HEAD/GET 无法完成或元数据不符、完整 200 回退、传输中断或短读。遇到第一处失败即停止本次取数，此前已验实并落盘的块仍可续传；直接重试即可。
- `block-digest`：某块收齐后与清单摘要不符。该块作废并停止本次取数，其他已验实的块保留；重试会重新索取这一块。
- `local-io`：工作目录读写或安装失败。旧 `dst` 仍完整。
- `work-identity`：`work_dir` 属于另一个任务（不同 `path`、清单或目标）。原状态保留，改用正确的工作目录。

同一次取数不会额外重试或超额请求；回源有有限超时，连接在每次交换结束时释放。把 `on_checkpoint` 设为可抛异常/直接退出的回调可用于在 `"block-ready"`（某块已可跨进程续传）或 `"before-install"`（全部块齐备、替换前）处中断进程；重启后以相同入口和 `work_dir` 再调用即可。`before-install` 时刻旧 `dst` 仍可读，且工作目录中普通文件的逻辑大小之和不超过 `size + block_size + 16 KiB`。

### 额度规划

需要补块时先发一次完整 HEAD（identity 编码，不计入额度）核对强 ETag、长度和 `X-Range-Window`（缺省 1 MiB）。随后在多组完整缺块中选出“新增可验证字节最多”的一组，并决定用哪些互不重叠、宽度不超过读窗、两端落在所选缺块内的闭区间覆盖它们；区间可以穿过已验证块，但不得包含未选的缺块，穿过部分同样按实际宽度计入 `budget`。平手依次取总宽度更小、GET 数更少、所选块号字典序更小。GET 按起点升序逐个发出，以清单 ETag 作 `If-Range`，只有精确匹配的 206、相同强 ETag、正确的 `Content-Range`（含总长）、声明长度和完整正文才被接受。

最小可运行示例见 `tests/test_artifact_downloader.py`（用真实回环 HTTP 与可控进程退出覆盖损坏重开、`deferred`、块摘要失败后续传、`origin-version` 以及两次进程中断后的离线安装）：

