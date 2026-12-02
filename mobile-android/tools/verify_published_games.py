import concurrent.futures, hashlib, io, json, pathlib, time, urllib.parse, urllib.request, zipfile
base = "https://raw.githubusercontent.com/Sean-Pereksta/Magic/e5a563dd5c130cd35081163192725f2ef72071c2/mobile-android/distribution/"
out = pathlib.Path("mobile-android/distribution/published-game-checks.json")
def fetch(url, limit, prefix=False):
    for attempt in range(3):
        try:
            with urllib.request.urlopen(urllib.request.Request(url,headers={"User-Agent":"CatnMice-Mobile", "Accept":"*/*"}), timeout=45) as response:
                data=response.read(limit if prefix else limit+1)
                if len(data)>limit: raise ValueError("file limit exceeded")
                return data,response.geturl(),response.headers.get_content_type()
        except Exception:
            if attempt==2: raise
            time.sleep(1+attempt)
def check_pack(g):
    try:
        data,url,mime=fetch(g['url'],128<<20)
        assert hashlib.sha256(data).hexdigest()==g['sha256'] and len(data)==g['bytes'], 'size/checksum mismatch'
        with zipfile.ZipFile(io.BytesIO(data)) as pack:
            info=pack.infolist()
            assert len(info)<=12000 and sum(i.file_size for i in info)<=512<<20, 'extraction limit'
            assert g['entry'] in pack.namelist() and pack.testzip() is None, 'entry/crc'
            for f in info:
                name=f.filename.removesuffix('/') if f.is_dir() else f.filename
                assert len(name)<=2048 and not any(x in name for x in ['\\',':','\0']) and not any(x in ('','.','..') for x in name.split('/')), 'unsafe path'
            assert '<' in pack.read(g['entry'])[:2000].decode('utf-8-sig',errors='replace')
        return {'id':g['id'],'ok':True,'bytes':len(data),'entries':len(info)}
    except Exception as e: return {'id':g['id'],'ok':False,'error':str(e)}
def check_url(g):
    try:
        data,landed,mime=fetch(g['url'],25000,True)
        assert mime in ('text/html','application/xhtml+xml') and b'<' in data, 'not HTML: '+mime
        assert not ('Site not found' in data.decode(errors='ignore')[:800] or b'There isn\xe2\x80\x99t a GitHub Pages site here' in data), 'unpublished page'
        return {'id':g['id'],'ok':True,'url':landed}
    except Exception as e: return {'id':g['id'],'ok':False,'error':str(e)}
catalog=json.loads(fetch(base+'catalog.json',1<<20)[0])['games']
web=json.loads(fetch(base+'catalog-online.json',1<<20)[0])['games']
with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool: packs=list(pool.map(check_pack,catalog))
with concurrent.futures.ThreadPoolExecutor(max_workers=6) as pool: urls=list(pool.map(check_url,web))
report={'commit':'e5a563dd5c130cd35081163192725f2ef72071c2','packs':packs,'online':urls}
print(json.dumps({k:[r['id'] for r in v if not r['ok']] for k,v in [('packs',packs),('online',urls)]}))
out.write_text(json.dumps(report,indent=2)+'\n')
