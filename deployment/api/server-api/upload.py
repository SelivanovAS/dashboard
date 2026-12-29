"""Штатный региональный приёмник, транспорт до API через локальный сокет."""
import http.client
import importlib.util
import socket
import sys
from urllib.parse import urlencode


def serve(region):
    short, port = {'hmao': ('hmao', 8784), 'sverdlovsk_yanao': ('ural', 8785),
                   'bashkortostan': ('bashkortostan', 8786), 'tyumen': ('tyumen', 8787)}[region]
    host = f'api-{short}.delosud.ru'
    spec = importlib.util.spec_from_file_location(
        'regional_relay', f'/opt/court-monitor-upload-{short}/{short}_upload_relay.py')
    relay = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = relay
    spec.loader.exec_module(relay)
    if relay.UPSTREAM != 'https://' + host or relay.IMPORT_PATH != '/admin/import-dump':
        raise ValueError('Шлюз другой территории')

    class Local(http.client.HTTPConnection):
        def connect(self):
            self.sock = socket.socket(socket.AF_UNIX)
            self.sock.settimeout(self.timeout)
            self.sock.connect(f'/run/sbersud-api-{region}.sock')

    def post(secret, body, origin=''):
        client = Local(host, timeout=8 if body == relay.AUTH_PROBE else relay.UPSTREAM_TIMEOUT)
        try:
            headers = {'Content-Type': 'application/json', 'Connection': 'close'}
            if origin:
                headers['Origin'] = origin
            client.request('POST', relay.IMPORT_PATH + '?' + urlencode({'secret': secret}), body, headers)
            with client.getresponse() as response:
                data = response.read(65537)
                if len(data) > 65536 or 300 <= response.status < 400:
                    raise ValueError('Некорректный ответ API')
                return response.status, {k: response.headers[k] for k in relay.FORWARD_HEADERS
                                         if k in response.headers}, data
        finally:
            client.close()
    relay.RelayServer(('127.0.0.1', port), worker_post=post).serve_forever()


if __name__ == '__main__':
    serve(sys.argv[1])
