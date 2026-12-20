"""Read-only mirror of the regional executor's committed card files."""
from pathlib import Path
import hashlib
import json
import os
import pwd
import shutil
import subprocess
import tempfile

import sys
REPOS={'hmao':'dashboard','sverdlovsk_yanao':'dashboard-ural','bashkortostan':'dashboard-bashkortostan','tyumen':'dashboard-tyumen'}
REGION=sys.argv[1] if len(sys.argv)==2 else 'hmao'
SOURCE=Path('/opt/court-monitor') / REPOS[REGION]
ROOT=Path('/srv/projects/sbersud/api') / REGION
FILES=['cases.json','cases_bank.json']


def hashes(root):
    result={}
    for name in FILES:
        path=root/name
        if path.is_symlink() or not path.is_file():raise ValueError('Invalid source file')
        with path.open('rb') as stream:result[name]=hashlib.file_digest(stream,'sha256').hexdigest()
    return result


def main():
    os.umask(0o077)
    state=ROOT/'state';target=state/'api-index.json';lock=SOURCE/'ops/mac-local-run/.run.lock'
    if ROOT.resolve()!=ROOT or state.resolve()!=state:raise ValueError('Invalid state directory')
    if lock.exists():print(json.dumps({'deferred':'existing_executor_busy'}));return
    before=hashes(SOURCE/'data')
    if target.is_symlink():raise ValueError("Invalid index")
    if target.exists():
        index=json.loads(target.read_text())
        payload={key:value for key,value in index.items() if key!='sha256'}
        valid=hashlib.sha256(json.dumps(payload,ensure_ascii=False,separators=(',',':')).encode()).hexdigest()==index.get('sha256')
        if valid and index.get('region')==REGION and index.get('source_hashes')==before:
            if lock.exists() or hashes(SOURCE/'data')!=before:raise ValueError('Source changed')
            os.utime(target,None)
            print(json.dumps({'verified':True,'changed':False}));return
    with tempfile.TemporaryDirectory(prefix='.index-',dir=state) as temporary:
        directory=Path(temporary)
        for name in FILES:shutil.copyfile(SOURCE/'data'/name,directory/name)
        if lock.exists() or hashes(directory)!=before or hashes(SOURCE/'data')!=before:raise ValueError('Source changed')
        output=directory/'api-index.json'
        subprocess.run(['/usr/local/bin/node',str(ROOT/'current/server-api/data-index.mjs'),str(directory),str(output),REGION],check=True,stdout=subprocess.DEVNULL)
        user=pwd.getpwnam('sbersud-api-'+REGION);os.chown(output,user.pw_uid,user.pw_gid)
        os.replace(output,target)
        fd=os.open(state,os.O_RDONLY)
        try:os.fsync(fd)
        finally:os.close(fd)
    print(json.dumps({'verified':True,'changed':True}))


if __name__=='__main__':main()
