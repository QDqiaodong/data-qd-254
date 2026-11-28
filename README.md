# HTTP Byte-Range Origin

静态资源源站支持单个 HTTP bytes 区间，用于续传或按需读取对象片段。闭合区间、开放末尾区间和 suffix 区间都返回实际的 206 字节以及 Content-Range、Content-Length 和稳定内容 ETag。不可满足的区间返回 416 和完整长度；格式错误或多区间返回 400。If-Range 与当前 ETag 不同则忽略 Range 并返回完整表示。HEAD 返回对应状态和头，但不发响应体。

只服务进程内固定资源，仅处理单区间；没有文件系统路径解析、动态资源、压缩协商或条件 If-None-Match 支持。与选择编码不同，本仓输出同一表示的字节子集。Python 3.9+，仅标准库。使用回环 HTTP 测试。运行：python3 -m unittest discover -s tests -v；python3 demo.py。
