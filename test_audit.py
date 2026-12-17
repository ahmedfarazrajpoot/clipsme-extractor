"""Offline contract checks. No credentials, network requests or runtime storage writes."""
import io
import json
import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch, MagicMock
from urllib.parse import parse_qs, urlencode, urlsplit

import server

PASS=int(os.environ.get("AUDIT_PASS", "1"))
URL="https://www.youtube.com/watch?v=abcdefghijk" if PASS==1 else "https://youtu.be/abcdefghijk?t=28"
SITE="https://clipsme.vercel.app" if PASS==1 else "https://ahmedfarazrajpoot.github.io"

class Audit(unittest.TestCase):
    def setUp(self):
        folder=self.enterContext(tempfile.TemporaryDirectory())
        self.tmp=Path(folder)
        self.enterContext(patch.multiple(server, CACHE_DIR=folder,
            RUNTIME_COOKIES_FILE=str(self.tmp/"cookies.txt"), RUNTIME_PROXY_FILE=str(self.tmp/"proxy.txt"),
            RUNTIME_AI_KEYS_FILE=str(self.tmp/"ai.json")))
        self.enterContext(patch.dict(os.environ, {"CLIPSME_OWNER_TOKEN":""}))
        self.enterContext(patch.multiple(server, _request_counts={}, _request_minute=-1, _quota_day=-1, _quota_used=0))
        self.enterContext(patch.object(server,"urlopen",side_effect=AssertionError("offline")))
        self.enterContext(patch.object(server.subprocess,"run",side_effect=AssertionError("offline")))

    def call(self,path,method="GET",body=b"",headers=None,**params):
        h=server.Handler.__new__(server.Handler)
        h.path=path+("?"+urlencode(params) if params else "")
        h.command=method
        h.client_address=("192.0.2.5",1000)
        h.headers={"Host":"test.example","Origin":SITE,"Content-Length":str(len(body)),**(headers or {})}
        h.rfile=io.BytesIO(body)
        h.wfile=io.BytesIO()
        response={}
        h.send_response=lambda code: response.update(status=code)
        h.send_header=lambda k,v: response.update({k:v})
        h.end_headers=lambda:None
        getattr(h,"do_"+method)()
        raw=h.wfile.getvalue()
        return response["status"], json.loads(raw) if raw else {},response

    def test_073(self):
        with patch.multiple(server, POT_LAST_ERR="internal details", WARP_LAST_ERR="internal details",
                            LAST_IT_REASON="internal details",pot_server_alive=lambda:False,warp_alive=lambda:False,
                            active_cookies_info=lambda:("private-file","env-secret")):
            code,data,h=self.call("/health")
            self.assertEqual(code,200)
            self.assertTrue(data["ok"] and data["cookiesSaved"])
            self.assertEqual((data["minHighlightSeconds"],data["clipResolution"]),(60,"1080p"))
            self.assertNotIn("internal details",json.dumps(data))
            self.assertNotIn("private-file",json.dumps(data))
            self.assertEqual(self.call("/health","HEAD")[1],{})

    def test_074(self):
        replay=dict(duration=300,heatmap=[1],language="hi" if PASS==1 else "",
                    automatic_captions={"hi-orig":{}})
        with patch.object(server.subprocess,"run",return_value=MagicMock(stdout=json.dumps(replay))),patch.object(server,"active_proxy_url",return_value=""):
            self.assertEqual(server._replay_info("abcdefghijk")["language"],"hi")
        info=dict(id="abcdefghijk",duration=320)
        lines=[dict(t=21,text="Hello world")]
        with patch.object(server,"_replay_info",return_value=None),patch.object(server,"_fetch_yt_info_and_captions",return_value=(info,lines)):
            for path in ("/info","/captions"):
                self.assertEqual(self.call(path,url=URL,highlights=1)[1]["lines"],lines)
                self.assertEqual(self.call(path,url="https://example.org/watch?v=abcdefghijk")[0],400)
                self.assertEqual(self.call(path,url=URL.replace("abcdefghijk","abcdefghijkZZ"))[0],400)

    def test_075(self):
        with patch.object(server,"fetch",return_value=("source",None)) as fetch,patch.object(server,"trim_and_crop_clip",return_value=("0123456789abcdef.mp4",None)) as cut:
            status,_,headers=self.call("/download",url=URL,start=12,end=78,quality="1080")
            self.assertEqual(status,302)
            location = urlsplit(headers["Location"])
            self.assertEqual(location.path, "/file/0123456789abcdef.mp4")
            query = parse_qs(location.query)
            self.assertEqual(query["trimmed"], ["1"])
            self.assertTrue(server._file_authorized("0123456789abcdef.mp4", query))
            cut.assert_called_once()
            fetch.reset_mock()
            for bad in ["-2","bad","78","80"]:
                self.assertEqual(self.call("/download",url=URL,start=bad,end=78)[0],400)
            self.assertEqual(self.call("/download",url=URL,start=0,end=server.MAX_CLIP_SECONDS+1)[0],400)
            self.assertEqual(self.call("/download","HEAD",url=URL)[0],405)
            fetch.assert_not_called()

    def test_076(self):
        bad=self.call("/upload","POST",b"not video"*1024)
        self.assertEqual(bad[0],403)
        self.assertFalse(list(self.tmp.glob("*.tmp")))
        self.assertEqual(self.call("/clip",file="a"*16+".mp4",start=0,end=60)[0],403)
        self.assertEqual(self.call("/analyze",url=URL)[0],403)
        with patch.dict(os.environ, {"CLIPSME_OWNER_TOKEN":"unit-test-token"}), patch.object(server,"method1_analyze",return_value=({"clips":[]},None)) as analyze:
            headers={"X-ClipsMe-Owner-Token":"unit-test-token"}
            self.assertEqual(self.call("/analyze",headers=headers,url=URL,file="a"*16+".mp4")[0],400)
            req=dict(url=URL,min_len=15,max_len=45,count=999)
            r=self.call("/analyze",headers=headers,**req) if PASS==1 else self.call("/analyze","POST",json.dumps(req).encode(),headers)
            self.assertEqual(r[0],200)
            self.assertEqual(analyze.call_args.kwargs["count"],24)
            self.assertGreaterEqual(analyze.call_args.kwargs["min_len"],60)
            self.assertGreaterEqual(analyze.call_args.kwargs["max_len"],60)
    def test_077(self):
        method = "DELETE" if PASS==1 else "POST"
        for path in ("/cookies","/proxy","/ai-keys"):
            self.assertEqual(self.call(path,method,b'{}')[0],403)
        with patch.dict(os.environ, {"CLIPSME_OWNER_TOKEN":"unit-test-token"}):
            headers={"X-ClipsMe-Owner-Token":"unit-test-token"}
            self.assertEqual(self.call("/ai-keys","POST",b'{"OPENAI_API_KEY":"temporary"}',headers)[0],403)
            with patch.object(server,"ENABLE_RUNTIME_SETTINGS",True):
                self.assertEqual(self.call("/ai-keys","POST",b'{"OPENAI_API_KEY":"temporary"}',headers)[0],200)
                self.assertTrue(Path(server.RUNTIME_AI_KEYS_FILE).exists())
                self.assertEqual(self.call("/ai-keys","DELETE",headers=headers)[0],200)
                self.assertFalse(Path(server.RUNTIME_AI_KEYS_FILE).exists())
            self.assertFalse(server._authorize_admin({**headers,"Origin":"http://clipsme.vercel.app"})[0])
            self.assertFalse(server._authorize_admin({**headers,"Origin":"https://clipsme.vercel.app:444"})[0])

    def test_078(self):
        self.assertEqual(self.call("/yt-api",endpoint="unknown")[0],400)
        with patch.object(server,"YOUTUBE_API_KEY",""):
            self.assertEqual(self.call("/yt-api",endpoint="videos")[0],503)
        with patch.object(server,"YOUTUBE_API_KEY","fixture"),patch.object(server,"urlopen") as open_api:
            response=open_api.return_value.__enter__.return_value
            response.status=200
            response.read.return_value=b'{"items":[]}'
            self.assertEqual(self.call("/yt-api",endpoint="videos" if PASS==1 else "channels",key="input")[0],200)
            response.read.assert_called_once_with(5_000_000)
            self.assertNotIn("input",open_api.call_args.args[0].full_url)
            with patch.object(server,"YOUTUBE_DAILY_BUDGET",1):
                self.assertEqual(self.call("/yt-api",endpoint="search")[0],429)
                open_api.assert_called_once()

    def test_080(self):
        fw,cv=MagicMock(),MagicMock()
        fw.WhisperModel.return_value.transcribe.return_value=([MagicMock(start=1.125,end=3,text=" hello ")],None)
        cap=cv.VideoCapture.return_value
        cap.read.return_value=(True,MagicMock(shape=(100,200,3)))
        cv.CascadeClassifier.return_value.detectMultiScale.return_value=[(0,0,12,10),(100,0,40,40)]
        with patch.dict(sys.modules,{"faster_whisper":fw,"cv2":cv}), patch.multiple(server,_WHISPER_CACHE={},_CV2_CASCADE=None,_has_mod=lambda _:True):
            for _ in range(2):
                self.assertEqual(server._transcribe_with_whisper_if_available("fixture"),([dict(t=1.12,end=3,text="hello")],"faster-whisper"))
            fw.WhisperModel.assert_called_once()
            self.assertEqual(server._opencv_face_focus_batch("fixture",[PASS,3]),[.6,.6])
            cap.release.assert_called_once()

    def test_082(self):
        first=server._get_lock("hold")
        refs=[server._get_lock(str(i)) for i in range(530)]
        self.assertIs(first,server._get_lock("hold"))
        for name in ["fresh.part","fresh.trim.tmp.mp4","done.mp4"]:
            (self.tmp/name).write_bytes(b"a")
        with patch.object(server,"CACHE_MAX_MB",0):
            server.prune_cache()
        self.assertEqual(sorted(x.name for x in self.tmp.iterdir()),["fresh.part","fresh.trim.tmp.mp4"])

    def test_087(self):
        for path in ("/proxy","/cookies","/ai-keys","/health"):
            status,_,headers=self.call(path,"OPTIONS")
            self.assertEqual(status,204)
            self.assertEqual(headers["Vary"],"Origin")
            self.assertEqual(headers["Access-Control-Allow-Origin"],"*" if path=="/health" else SITE)
            self.assertIn("X-ClipsMe-Trimmed",headers["Access-Control-Expose-Headers"])

    def test_088(self):
        self.assertIn(server._source_host(URL),server.ALLOWED_HOSTS)
        for url in ("invalid","file:///fixture","https://example.invalid"):
            self.assertEqual(self.call("/download",url=url)[0],400)
        self.assertEqual(self.call("/file/invalid.mp4")[0],404)
        name="0123456789abcdef.mp4"
        (self.tmp/name).write_bytes(b"fixture")
        path="/file/"+name
        self.assertEqual(self.call(path,"HEAD")[0],404)
        with patch.object(server.time,"time",return_value=1000):
            location=server._file_redirect(name,"1")
            self.assertEqual(urlsplit(location).path,path)
            self.assertEqual(self.call(location,"HEAD")[0],200)
            self.assertEqual(self.call(location.replace("trimmed=1","trimmed=0"),"HEAD")[0],404)
        with patch.object(server.time,"time",return_value=1000+server.FILE_LINK_TTL_SECONDS):
            self.assertEqual(self.call(location,"HEAD")[0],404)

    def test_request_rate_limit(self):
        with patch.object(server,"RATE_LIMIT_PER_MIN",1):
            self.assertEqual(self.call("/v1/info",url="invalid")[0],400)
            self.assertEqual(self.call("/download",url=URL)[0],429)

if __name__=="__main__":
    unittest.main()
