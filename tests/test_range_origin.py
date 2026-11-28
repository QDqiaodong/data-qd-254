import threading
import unittest
from http.client import HTTPConnection
from range_origin import RangeOrigin, select_range


class RangeTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.body = b"0123456789"
        cls.server = RangeOrigin(("127.0.0.1", 0), {"/asset": ("application/octet-stream", cls.body)})
        cls.worker = threading.Thread(target=cls.server.serve_forever); cls.worker.start()

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown(); cls.worker.join(); cls.server.server_close()

    def request(self, headers=None, method="GET"):
        conn = HTTPConnection(*self.server.server_address, timeout=2)
        try:
            conn.request(method, "/asset", headers=headers or {})
            response = conn.getresponse(); return response.status, response.headers, response.read()
        finally: conn.close()

    def test_closed_open_and_suffix_ranges_are_real_http(self):
        for header, part, content_range in (("bytes=2-5",b"2345","bytes 2-5/10"),("bytes=7-",b"789","bytes 7-9/10"),("bytes=-3",b"789","bytes 7-9/10")):
            status, headers, body = self.request({"Range":header})
            self.assertEqual((status, body, headers["Content-Range"]),(206,part,content_range))
            self.assertEqual(int(headers["Content-Length"]),len(part))

    def test_unsatisfiable_and_malformed_ranges(self):
        status, headers, body = self.request({"Range":"bytes=15-"})
        self.assertEqual((status,headers["Content-Range"],body),(416,"bytes */10",b""))
        self.assertEqual(self.request({"Range":"bytes=0-1,4-5"})[0],400)
        self.assertEqual(self.request({"Range":"items=0-1"})[0],400)

    def test_if_range_stale_falls_back_to_full_current_representation(self):
        _, initial, _ = self.request()
        status, headers, body = self.request({"Range":"bytes=0-2","If-Range":"stale"})
        self.assertEqual((status,body),(200,self.body))
        status, headers, body = self.request({"Range":"bytes=0-2","If-Range":initial["ETag"]})
        self.assertEqual((status,body),(206,b"012"))

    def test_head_matches_selected_representation_without_body(self):
        _, get_headers, _ = self.request({"Range":"bytes=1-3"})
        status, headers, body = self.request({"Range":"bytes=1-3"},"HEAD")
        self.assertEqual((status,body),(206,b""))
        for key in ("Content-Length","Content-Range","ETag"): self.assertEqual(headers[key],get_headers[key])

    def test_range_parser_edges(self):
        self.assertEqual(select_range("bytes=-20",10),(0,9))
        self.assertIsNone(select_range("bytes=-1",0))
        with self.assertRaises(ValueError): select_range("bytes=-0",10)
