import struct
from functools import reduce
from operator import xor
def record(op,*args):
    return struct.pack('<IH'+'H'*len(args),3+len(args),op,*args)
p=struct.pack('<IHhhhhHI',0x9ac6cdd7,0,0,0,1440,1440,1440,0)
p+=struct.pack('<H',reduce(xor,struct.unpack('<10H',p)))
records=[record(0x020b,0,0),record(0x020c,1440,1440),record(0x02fc,0,255,0,0),record(0x012d,0),record(0x041b,1300,1300,100,100),record(0)]
raw=b''.join(records)
data=p+struct.pack('<HHHIHIH',1,9,768,9+len(raw)//2,1,max(map(len,records))//2,0)+raw

import sys,io,shutil,runpy
from PIL import Image
sys.path.insert(0,'.')
from docreader.parser.pptx_media import rasterize_media_bytes
assert shutil.which("magick") and not shutil.which("convert")
assert runpy.run_path('/base.py')['rasterize_media_bytes']('picture.wmf',data) is None
print("main: WMF missing")
from docreader.parser.office_process import SandboxExecutor
run=SandboxExecutor.execute_in_sandbox
def trace(self,cmd):
    result=run(self,cmd)
    print(result)
    return result
SandboxExecutor.execute_in_sandbox=trace
im=Image.open(io.BytesIO(rasterize_media_bytes('picture.wmf',data))).convert('RGB')
pixel=im.getpixel((im.width//2,im.height//2))
print("patched:",im.size,pixel)
assert pixel==(255,0,0)


