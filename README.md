# HTTP Byte-Range Origin

静态资源源站支持单个 HTTP bytes 区间，用于续传或按需读取对象片段。闭合区间、开放末尾区间和 suffix 区间都返回实际的 206 字节以及 Content-Range、Content-Length 和稳定内容 ETag。不可满足的区间返回 416 和完整长度；格式错误或多区间返回 400。If-Range 与当前 ETag 不同则忽略 Range 并返回完整表示。HEAD 返回对应状态和头，但不发响应体。

只服务进程内资源，仅处理单区间；没有文件系统路径解析、多区间、条件删除、磁盘持久化或压缩协商。与选择编码不同，本仓输出同一表示的字节子集。Python 3.9+，仅标准库。使用回环 HTTP 测试。运行：python3 -m unittest discover -s tests -v；python3 demo.py。

## 条件发布

`RangeOrigin.publish(path, mime, body, if_match=None)` 在进程内发布新版本：

- 路径最多 16 个，单个 body 最多 1 MiB；`body` 必须是 `bytes`，`mime` 必须是非空字符串。
- 成功返回 `("created", etag)`（新路径）或 `("updated", etag)`（替换）。每次成功发布都生成新的不透明强 ETag，即使字节与上一版完全相同；客户端不得依赖其生成方式。
- 条件不满足返回 `("conflict", current_etag)` 且不改变资源；路径不存在时 `current_etag` 为 `None`。
- `if_match=None` 只能创建不存在的路径；替换已有资源必须传入发布开始时的当前 ETag，值完全相等才允许写入。

## 并发一致性

服务器使用线程模型，发布与读取共享一把锁。每个资源以不可变的 `(mime, body, etag)` 元组存放，请求在锁内取出整个元组作为版本快照后再释放锁，因此一次 GET/HEAD/Range 的状态码、ETag、Content-Length、Content-Range、Content-Type 与响应体全部来自同一个完整版本，不会跨版本拼接。两个发布者持同一旧 ETag 并发替换同一路径时，恰好一个成功，其余得到 `conflict` 且不会覆盖胜者；不同路径互不影响。发布完成后的新请求立即看到新版本；已经取得快照的在途请求可以完整返回旧版本。
