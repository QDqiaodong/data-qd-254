import threading
from http.client import HTTPConnection
from range_origin import RangeOrigin


def main():
    body = b"release-2026"
    with RangeOrigin(("127.0.0.1",0),{"/artifact":("application/octet-stream",body)}) as server:
        worker=threading.Thread(target=server.serve_forever); worker.start()
        try:
            conn=HTTPConnection(*server.server_address,timeout=2)
            conn.request("GET","/artifact",headers={"Range":"bytes=8-"}); r=conn.getresponse(); part=r.read()
            assert r.status==206 and part==b"2026" and r.getheader("Content-Range")=="bytes 8-11/12"
            print(f"GET Range → {r.status} {r.getheader('Content-Range')}，实际字节={part.decode()}")
            conn.request("GET","/artifact",headers={"Range":"bytes=99-"}); r=conn.getresponse(); r.read()
            assert r.status==416 and r.getheader("Content-Range")=="bytes */12"
            print(f"越界区间 → {r.status} {r.getheader('Content-Range')}")
            conn.close()
        finally: server.shutdown(); worker.join()

if __name__ == "__main__": main()
