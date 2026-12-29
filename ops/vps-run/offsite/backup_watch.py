"""Независимая проверка ночных копий. В уведомления не попадают данные дел."""
import datetime as dt
import hashlib
import http.client
import json
import os
from pathlib import Path
import shutil
import socket
import ssl
import subprocess
import sys

sys.path.insert(0,str(Path(__file__).resolve().parent))
import auto_backup as backup

MESSAGES = {
    "local":"Ночной архив пока хранится только на самом VPS. Отправка в облако выключена.",
    "missing":"Нет свежей подтверждённой копии в Cloud.ru. Проверьте ночное задание.",
    "quota":"Занято много места либо при росте копий не хватит выделенного лимита. Проверьте квоту.",
    "spool":"Мало места в очереди локальных копий. Проверьте передачу в Cloud.ru.",
    "disk":"Мало места для безопасного резервирования на основном диске VPS.",
    "timer":"Расписание резервного копирования выключено.",
    "fault":"Не удалось проверить состояние резервного копирования на VPS.",
    "test":"Тест личного оповещения о резервном копировании. Ответ не требуется."
}


def problems(policy, current):
    result = []
    expected = current.date()
    if (current.hour,current.minute) < (5,30):
        expected -= dt.timedelta(days=1)
    if not policy.get("cloud",True):
        result.append("local")
        fresh = [f for f in backup.folders() if expected <= backup.date_of(f.name)
                 <= current.date() and (f/"ready.json").exists() and (f/backup.FILE).exists()]
        if not fresh or backup.read(fresh[-1]/"ready.json")["objects"]["data"]["sha256"] != (
                backup.pack.hashed(fresh[-1]/backup.FILE)):
            result.append("missing")
    elif expected >= dt.date.fromisoformat(policy["start"]):
        days = [p for p in backup.folders() if (p / "verified.json").exists()]
        if not days:
            result.append("missing")
        else:
            last = days[-1]
            rec = backup.read(last/"verified.json")
            if (rec["run"] != last.name or not expected <= backup.date_of(last.name) <= current.date()
                    or not (last/backup.FILE).exists() or not rec["slots"]
                    or backup.private_file(last/backup.FILE) != rec["bytes"]
                    or not 0 <= (current-dt.datetime.fromisoformat(rec["verified"])).total_seconds() < 27*3600):
                result.append("missing")
            if rec["warning"]:
                result.append("quota")
    if sum(p.stat().st_size for p in backup.ROOT.rglob("*") if p.is_file()) > 1_500_000_000:
        result.append("spool")
    if shutil.disk_usage(backup.ROOT).free < 6_000_000_000:
        result.append("disk")
    for action in ("is-active","is-enabled"):
        if subprocess.run(["/usr/bin/systemctl",action,"--quiet","sbersud-offsite.timer"],
                          timeout=10).returncode:
            result.append("timer")
            break
    return result


def post(method, token, fields):
    host = "api.telegram.org"
    context = ssl.create_default_context()
    with socket.create_connection(("127.0.0.1",18321),timeout=8) as raw:
        with context.wrap_socket(raw,server_hostname=host) as tls:
            tls.settimeout(20)
            conn = http.client.HTTPSConnection(host,timeout=20)
            conn.sock = tls
            conn.request("POST","/bot"+token+"/"+method,body=json.dumps(fields).encode(),
                         headers={"Content-Type":"application/json","Connection":"close"})
            response = conn.getresponse()
            answer = json.loads(response.read(65536))
            if response.status != 200 or answer.get("ok") is not True:
                raise RuntimeError("request")
            return answer["result"]


def send(cfg, pin, text):
    chat = cfg["chat_id"]
    if not chat.isdigit() or hashlib.sha256(chat.encode()).hexdigest() != pin:
        raise ValueError("recipient")
    target = post("getChat", cfg["token"], {"chat_id":chat})
    if target["type"] != "private" or str(target["id"]) != chat:
        raise ValueError("private")
    response = post("sendMessage",cfg["token"],{"chat_id":chat,"text":text})
    if str(response["chat"]["id"]) != chat or not response.get("message_id"):
        raise RuntimeError("unconfirmed")


def main():
    os.umask(0o077)
    policy = backup.read(backup.POLICY)
    current = backup.now()
    try:
        issues = problems(policy, current)
    except Exception:
        issues = ["fault"]
    if sys.argv[1:] == ["--test"]:
        issues = ["test"]
    if not issues:
        print("Backup health OK")
        return
    text = "СберСуд. " + " ".join(MESSAGES[x] for x in issues)
    print(text,flush=True)
    if policy.get("notify"):
        marker = Path("/var/lib/sbersud-offsite/notice.json")
        key = [current.date().isoformat(),issues]
        if not marker.exists() or backup.read(marker)["key"] != key:
            path = Path(os.environ["CREDENTIALS_DIRECTORY"])/"telegram"
            cfg = dict(line.split("=",1) for line in path.read_text().splitlines()
                       if line and not line.startswith("#") and "=" in line)
            send(cfg,policy["notify"],text)
            backup.write(marker,{"key":key})
            print("Private notification accepted")
    if issues not in (["test"], ["local"]):
        sys.exit(1)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print("Backup monitor failed",type(exc).__name__)
        sys.exit(2)
