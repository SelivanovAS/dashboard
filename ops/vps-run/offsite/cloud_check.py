"""Cloud.ru — подготовка правила защиты и изолированная проверка на синтетическом файле.

Политика выводится для проверки владельцем, автоматически не применяется.
Проверка не принимает пути к данным. Для неё нужен выделенный ключ с правами
только на один бакет. Настоящие резервные копии этот модуль не отправляет.
"""
import argparse
import contextlib
import hashlib
import json
import os
import stat
import uuid

BUCKET = "<SBERSUD_BUCKET>"
ENDPOINT = "https://s3.cloud.ru"
# Объём в байтах. Отдельный запас на новые версии и сопутствующие данные.
BUDGET = 14_000_000_000


def deny_deletion(tenant, account):
    principal = f"arn:aws:iam::{uuid.UUID(tenant)}:service_account/{uuid.UUID(account)}"
    resource = f"arn:aws:s3:::{BUCKET}"
    return {"Version": "2012-10-17", "Statement": [{
        "Sid": "DenyBackupAccountDeletion", "Effect": "Deny",
        "Principal": {"AWS": principal}, "Action": "s3:Delete*",
        "Resource": [resource, resource + "/*"],
    }]}


def credentials(path):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        info = os.fstat(stream.fileno())
        if (not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid()
                or info.st_nlink != 1 or info.st_mode & 0o077 or info.st_size > 8192):
            raise PermissionError("Небезопасный файл доступа")
        data = json.load(stream)
    if set(data) != {"tenant", "id", "secret"} or not all(
            type(v) is str and v.strip() == v and v for v in data.values()):
        raise ValueError("Неверный формат файла доступа")
    return str(uuid.UUID(data["tenant"])) + ":" + data["id"], data["secret"]


def client(path):
    from botocore.config import Config
    import boto3
    key, secret = credentials(path)
    return boto3.client("s3", aws_access_key_id=key, aws_secret_access_key=secret,
                        region_name="ru-central-1", endpoint_url=ENDPOINT,
                        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                                      connect_timeout=6, read_timeout=45,
                                      retries={"total_max_attempts": 1}, proxies={}))


def check_space(api, requested, limit=BUDGET):
    """При неполном ответе или превышении лимита загрузка запрещена."""
    if not 0 < requested <= limit <= BUDGET:
        raise ValueError("Неверный размер или лимит")
    used = 0
    for operation, group, kwargs in [
            ("list_object_versions", "Versions", {}),
            ("list_multipart_uploads", "Uploads", {})]:
        end = False
        for page in api.get_paginator(operation).paginate(Bucket=BUCKET, **kwargs):
            if end or not isinstance(page.get("IsTruncated"), bool):
                raise ValueError("Неполная опись облака")
            for item in page.get(group, []):
                if operation == "list_multipart_uploads":
                    raise ValueError("Есть незавершённые загрузки")
                if type(item["Size"]) is not int or item["Size"] < 0:
                    raise ValueError("Неизвестный размер версии")
                used += item["Size"]
            end = not page["IsTruncated"]
        if not end:
            raise ValueError("Обрыв описи")
    if used + requested > limit:
        raise ValueError("Недостаточно свободного места в пределах лимита")
    return used


def probe(api, *, test_deny=False):
    """Файл создаётся под случайным именем, для проверки отказа используется только он."""
    key = "checks/" + uuid.uuid4().hex + ".bin"
    content = os.urandom(256)
    used = check_space(api, len(content))
    check = hashlib.sha256(content).hexdigest()
    args = {"Bucket": BUCKET, "Key": key}
    if api.list_objects_v2(Bucket=BUCKET, Prefix=key, MaxKeys=1)["KeyCount"] != 0:
        raise ValueError("Контрольное имя уже занято")
    api.put_object(**args, Body=content, ContentType="application/octet-stream",
                   StorageClass="STANDARD", Metadata={"sha256": check})

    def verify():
        result = api.get_object(**args)
        with contextlib.closing(result["Body"]) as stream:
            if (result["ContentLength"] != len(content)
                    or result["Metadata"].get("sha256") != check
                    or stream.read(len(content) + 1) != content):
                raise ValueError("Контрольный файл не совпадает")

    verify()
    if test_deny:
        # Подлинник до конца проверки остаётся в памяти. Чужой путь задать нельзя.
        try:
            api.delete_object(**args)
        except api.exceptions.ClientError as exc:
            if (exc.response.get("ResponseMetadata", {}).get("HTTPStatusCode") != 403
                    or exc.response.get("Error", {}).get("Code") != "AccessDenied"):
                raise RuntimeError("Нет подтверждения запрета удаления") from None
        else:
            raise PermissionError("Удаление тестового файла разрешено")
        verify()
    return {"verified": True, "bytes": len(content), "prior_bytes": used, "key": key,
            "denial_verified": test_deny}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_subparsers(dest="operation", required=True)
    rule = modes.add_parser("policy")
    rule.add_argument("tenant")
    rule.add_argument("account")
    upload = modes.add_parser("test-upload")
    upload.add_argument("credential_file")
    upload.add_argument("--protection-confirmed", action="store_true", required=True)
    upload.add_argument("--test-deny", action="store_true",
                        help="Запросить удаление только созданного тестового файла и проверить отказ")
    args = parser.parse_args()
    try:
        if args.operation == "policy":
            print(json.dumps(deny_deletion(args.tenant, args.account), indent=2))
        else:
            print(json.dumps(probe(client(args.credential_file), test_deny=args.test_deny)))
    except Exception as exc:
        # Исключения SDK могут содержать запросы, заголовки и сведения об аккаунте.
        raise SystemExit("Операция остановлена: " + type(exc).__name__) from None
