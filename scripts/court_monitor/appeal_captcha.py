"""Распознавание капчи апелляции ХМАО и выбранных судов первой инстанции Тюмени.

На попытку одна новая картинка и одна отправка кода. При отказе основной
модели включается резерв до конца поиска; ошибки резерва прекращают поиск.
"""
import base64
import binascii
from dataclasses import dataclass
from functools import lru_cache
from html.parser import HTMLParser
import logging
import os
import math
import re
import time
from urllib.parse import parse_qs, urljoin, urlsplit

import requests

from court_monitor import config, captcha_audit as audit, host_throttle, netutil, telemetry, openrouter_transport
from court_monitor import github_captcha
from court_monitor.regions.tyumen import FI_CAPTCHA_DEFAULT_DOMAINS
from court_monitor.parsing import (parse_search_page, parse_first_instance_search,
                                   is_no_data_page, detect_captcha_challenge)

ORIGIN = 'https://oblsud.hmao.sudrf.ru'
FORM_URL = ORIGIN + '/modules.php?name=sud_delo&srv_num=1&name_op=sf&delo_id=5&new=5'
ENDPOINTS = {
    'openrouter': 'https://openrouter.ai/api/v1/chat/completions',
}
ALLOWED_HOSTS = {'oblsud.hmao.sudrf.ru', audit.DOMAIN}
PROMPT = ('Read the five digits from left to right. Preserve leading zeros and repeated digits. '
          'Check that the last digit is included. Return only the five digits, without spaces '
          'or explanation. If you cannot read them, return UNKNOWN.')
PILOT_SECONDS = 180


@dataclass(frozen=True)
class _Scope:
    region: str = 'hmao'
    domain: str = audit.DOMAIN
    delo_id: int = 5
    table: str = 'g2_case'
    name_field: str = 'G2_PARTS__NAMESS'
    new: int = 5

    @property
    def origin(self):
        return 'https://' + self.domain.replace('--', '.')

    @property
    def hosts(self):
        return {self.domain, urlsplit(self.origin).netloc}

    @property
    def form_url(self):
        return self.origin + f'/modules.php?name=sud_delo&srv_num=1&name_op=sf&delo_id={self.delo_id}&new={self.new}'


HMAO_SCOPE = _Scope()


def _scope_for(court):
    domain = court.domain.replace('.tum.sudrf.ru', '--tum.sudrf.ru')
    if domain in audit.TYUMEN_COURTS:
        return _Scope('tyumen', domain, 1540005, 'g1_case', 'G1_PARTS__NAMESS', 0)
    if court.domain in ALLOWED_HOSTS:
        return HMAO_SCOPE
    return None


@lru_cache(maxsize=1)
def _tyumen_selection(raw):
    """Без настройки сохраняем прежние суды. Явный список заменяет их целиком."""
    if raw is None:
        return FI_CAPTCHA_DEFAULT_DOMAINS
    if not raw:
        return frozenset()
    domains = raw.split(',')
    selected = frozenset(domains)
    if len(domains) != len(selected) or not selected.issubset(audit.TYUMEN_COURTS):
        logging.getLogger(__name__).warning(
            'Некорректный TYUMEN_FI_CAPTCHA_COURTS. Распознавание в Тюмени отключено.')
        return frozenset()
    return selected


def enabled_for(court):
    scope = _scope_for(court)
    if scope is None:
        return False
    flag = 'HMAO_APPEAL_CAPTCHA_ENABLED' if scope.region == 'hmao' else 'TYUMEN_FI_CAPTCHA_ENABLED'
    kind = 'appeal' if scope.region == 'hmao' else 'first_instance'
    if config.REGION != scope.region or os.environ.get(flag) != '1':
        return False
    if scope.region == 'tyumen' and scope.domain not in _tyumen_selection(
            os.environ.get('TYUMEN_FI_CAPTCHA_COURTS')):
        return False
    return (court.enabled and court.source == 'sudrf' and court.court_type == kind
            and court.delo_id == scope.delo_id and court.srv_num == 1
            and court._delo_table == scope.table and court._name_field == scope.name_field
            and court._new_param == scope.new)


class _Stop(Exception):
    def __init__(self, status, http_status=None, *, reason=None):
        self.status, self.http_status, self.reason = status, http_status, reason


class _Form(HTMLParser):
    def __init__(self, scope=HMAO_SCOPE):
        super().__init__()
        self.scope = scope
        self.active = False
        self.fields = {}
        self.images = []
        self.action = ''
        self.method = ''
        self.forms = 0

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == 'form':
            self.active = attrs.get('name') == 'calform'
            if self.active:
                self.forms += 1
                self.action = urljoin(self.scope.form_url, attrs.get('action') or '/modules.php')
                self.method = attrs.get('method', 'get').lower()
        if not self.active:
            return
        if tag == 'input' and attrs.get('type', '').lower() == 'hidden' and attrs.get('name'):
            self.fields[attrs['name']] = attrs.get('value', '')
        if tag == 'img' and attrs.get('src', '').lower().startswith('data:'):
            self.images.append(attrs['src'])

    def handle_endtag(self, tag):
        if tag == 'form':
            self.active = False

    def checked_image(self):
        target = urlsplit(self.action)
        checks = (
            (self.forms == 1, 'form_count'),
            (self.method == 'get', 'form_method'),
            (target.scheme == 'https' and target.netloc in self.scope.hosts
             and target.path == '/modules.php', 'form_target'),
            (self.fields.get('delo_id') == str(self.scope.delo_id)
             and self.fields.get('delo_table') == self.scope.table, 'form_scope'),
            (self.fields.get('new') == str(self.scope.new), 'form_registry'),
            (self.fields.get('srv_num', '1') == '1', 'form_server'),
            (bool(self.fields.get('captchaid')), 'captcha_id'),
            (bool(self.images), 'image_missing'),
            (len(self.images) == 1, 'image_count'),
        )
        for valid, reason in checks:
            if not valid:
                raise _Stop('court_form', reason=reason)
        uri = self.images[0]
        # Ограничение до удаления пробелов: длинная строка из пробелов тоже отказ.
        if len(uri) > 200_000:
            raise _Stop('court_form', reason='image_size')
        header, comma, payload = uri[5:].partition(',')
        mime, semicolon, encoding = header.rpartition(';')
        ascii_space = ' \t\r\n\f'
        if (not comma or not semicolon or mime.strip(ascii_space).lower() != 'image/png'
                or encoding.strip(ascii_space).lower() != 'base64'):
            raise _Stop('court_form', reason='image_format')
        # WHATWG data URL: ASCII-пробелы допустимы; байты PNG не преобразуем.
        image = payload.translate(str.maketrans('', '', ascii_space))
        try:
            raw = base64.b64decode(image, validate=True)
        except (ValueError, binascii.Error):
            raise _Stop('court_form', reason='image_base64') from None
        if not raw.startswith(b'\x89PNG\r\n\x1a\n'):
            raise _Stop('court_form', reason='image_signature')
        return base64.b64encode(raw).decode('ascii')



class _ResultRegistry(HTMLParser):
    """Проверяем раздел по ссылкам именно тех строк, которые пойдут на приём."""
    def __init__(self, scope=HMAO_SCOPE):
        super().__init__()
        self.scope = scope
        self.cards = {}

    def handle_starttag(self, tag, attrs):
        if tag != 'a':
            return
        href = dict(attrs).get('href', '')
        target = urlsplit(urljoin(self.scope.origin + '/modules.php', href))
        query = parse_qs(target.query, keep_blank_values=True)
        if query.get('name_op') != ['case']:
            return
        cid, uid = query.get('case_id', []), query.get('case_uid', [])
        if len(cid) != 1 or len(uid) != 1:
            return
        valid = (target.scheme == 'https' and target.netloc in self.scope.hosts
                 and target.path == '/modules.php'
                 and query.get('delo_id') == [str(self.scope.delo_id)]
                 # Формы FI подтверждают new=0, но ссылки выдачи опускают
                 # этот дефолт. Для апелляции явный new=5 по-прежнему обязателен.
                 and query.get('new', ['0'] if self.scope.region == 'tyumen' else []) == [str(self.scope.new)]
                 and query.get('srv_num', ['1']) == ['1'])
        key = cid[0] + '|' + uid[0]
        self.cards[key] = self.cards.get(key, True) and valid

    def matches(self, rows):
        return all(self.cards.get(row.get('Ссылка', row.get('link', ''))) is True for row in rows)


def _timeout(remaining):
    left = remaining()
    if left <= 0.1:
        raise _Stop('deadline')
    # Сумма connect/read не превышает оставшийся бюджет на начало запроса.
    return (min(10, left / 3), min(45, left * 2 / 3))


def _court_get(session, url, remaining, phase, on_start=None, *, scope=HMAO_SCOPE, **kwargs):
    with host_throttle.request_slot(scope.origin, remaining=remaining) as allowed:
        if not allowed:
            raise _Stop('deadline')
        timeout = _timeout(remaining)
        if on_start:
            on_start()
        started = time.monotonic()
        request_id = telemetry.begin_fetch(scope.domain, f'капча поиска: {phase}')
        try:
            response = session.get(url, timeout=timeout, allow_redirects=False, **kwargs)
        except requests.Timeout:
            telemetry.finish_fetch_transport(request_id, 'read_timeout', time.monotonic() - started)
            raise _Stop('court_timeout') from None
        except requests.RequestException:
            telemetry.finish_fetch_transport(request_id, 'request_error', time.monotonic() - started)
            raise _Stop('court_network') from None
        telemetry.finish_fetch_transport(request_id, 'ok' if response.status_code == 200 else 'http_error',
                                         time.monotonic() - started, status=response.status_code)
        if response.status_code != 200:
            raise _Stop('court_http', response.status_code)
        return response.content.decode('windows-1251', errors='replace'), request_id


def _model(image, key, value, remaining, checkpoint, model=audit.MODEL):
    timeout = _timeout(remaining)
    provider = audit.FALLBACK_PROVIDER if model == audit.FALLBACK_MODEL else audit.PRIMARY_PROVIDER
    request = {'provider': provider, 'model': model, 'status': 'in_progress',
               'tariff_date': None,
               'reported_usd': None, 'cost_source': 'unknown',
               'prompt_tokens': 0, 'completion_tokens': 0, 'estimated_rub': 0.0,
               'usage_complete': False}
    value['model'] = model
    value['provider'] = provider
    if model == audit.FALLBACK_MODEL:
        value['fallback_used'] = True
    value['model_requests'].append(request)
    if provider == 'openrouter':
        value['usd_cost_complete'] = False
    value['model_calls'] += 1
    checkpoint('model_request')
    payload = {'model': model, 'temperature': 0,
               'max_tokens': 512 if model == audit.FALLBACK_MODEL else 64, 'messages': [
        {'role': 'user', 'content': [{'type': 'text', 'text': PROMPT},
         {'type': 'image_url', 'image_url': {'url': 'data:image/png;base64,' + image}}]}]}
    if model == audit.FALLBACK_MODEL:
        # Для пяти цифр отключаем рассуждения через параметр OpenRouter.
        payload['reasoning'] = {'enabled': False}
    started = time.monotonic()
    try:
        # GitHub получает только картинку; сессия суда остаётся в этом процессе.
        try:
            if isinstance(key, github_captcha.GithubCaptchaClient):
                response = key.post(payload, timeout)
            else:
                # Отдельная сессия: ключ модели никогда не попадает в запрос к суду.
                with requests.Session() as session:
                    response = session.post(ENDPOINTS[provider], headers={'Authorization': 'Bearer ' + key},
                                            json=payload, timeout=timeout, **openrouter_transport.options())
        except requests.Timeout:
            raise _Stop('model_timeout') from None
        except requests.RequestException:
            raise _Stop('model_network') from None
        if response.status_code != 200:
            raise _Stop('model_http', response.status_code)
        try:
            body = response.json()
            usage = body.get('usage') or {}
            inp, out = usage.get('prompt_tokens'), usage.get('completion_tokens')
            if type(inp) is int and type(out) is int and inp >= 0 and out >= 0:
                request.update(prompt_tokens=inp, completion_tokens=out, usage_complete=True)
                value['prompt_tokens'] += inp
                value['completion_tokens'] += out
            if provider == 'openrouter':
                # Стоимость API — в USD; тариф Cloud.ru к ней неприменим.
                cost = usage.get('cost')
                if type(cost) in (int, float) and math.isfinite(cost) and cost >= 0:
                    request.update(reported_usd=cost, cost_source='provider_usage')
                    value['reported_usd'] = round(value['reported_usd'] + cost, 12)
            choice = body['choices'][0]
            if choice.get('finish_reason') == 'length':
                raise _Stop('model_truncated')
            answer = choice['message']['content']
            if not isinstance(answer, str):
                raise ValueError()
        except (ValueError, TypeError, KeyError, IndexError, AttributeError):
            raise _Stop('model_response') from None
        request['status'] = 'answer_received' if re.fullmatch(r'[0-9]{5}', answer.strip()) else 'invalid_answer'
        return answer.strip()
    except _Stop as exc:
        request['status'] = exc.status
        if exc.http_status is not None:
            request['http_status'] = exc.http_status
        raise
    finally:
        if not request['usage_complete']:
            value['usage_complete'] = False
        if provider == 'openrouter':
            value['usd_cost_complete'] = all(r.get('reported_usd') is not None
                for r in value['model_requests'] if r.get('provider') == 'openrouter')
        request['seconds'] = round(time.monotonic() - started, 3)
        checkpoint('model_finished')


class Pilot:
    """Один объект на суд и прогон: максимум один поиск на каждой площадке."""
    def __init__(self, last_search=None, *, court=None):
        self.scope = _scope_for(court) if court is not None else HMAO_SCOPE
        if self.scope is None:
            raise ValueError('Суд не подключён к распознаванию капчи')
        self.value = audit.new_audit(region=self.scope.region, court=self.scope.domain,
                                     delo_id=self.scope.delo_id)
        self.used = False
        self.active_model = audit.MODEL
        self.github_backup = False
        self.last_search = audit.scoped(last_search, config.REGION, self.value['at'][:10],
                                        court=self.scope.domain)

    def checkpoint(self, phase):
        self.value['phase'] = phase
        audit.persist(self.value, config.PARSE_TELEMETRY_FILE)

    def use_fallback(self, reason):
        if self.active_model == audit.MODEL:
            self.active_model = audit.FALLBACK_MODEL
            self.value['fallback_reason'] = reason

    @staticmethod
    def route_failure(exc):
        return exc.status in ('model_network', 'model_timeout') or (
            exc.status == 'model_http' and exc.http_status in (401, 403, 407, 451, 502, 503, 504))

    def recognize(self, image, keys, remaining):
        """Qwen первой; максимум один переход на Nemotron за весь поиск."""
        while True:
            # Проверка до отметки использования: дедлайн не разрешает вызов резерва.
            _timeout(remaining)
            try:
                provider = (audit.FALLBACK_PROVIDER if self.active_model == audit.FALLBACK_MODEL
                            else audit.PRIMARY_PROVIDER)
                key = keys[provider]
                if not key:
                    self.value.update(provider=provider, model=self.active_model)
                    raise _Stop('model_missing_key')
                answer = _model(image, key, self.value, remaining, self.checkpoint, self.active_model)
            except _Stop as exc:
                if self.value.get('executor') == 'vps_tunnel' and self.github_backup and self.route_failure(exc):
                    raise
                if self.active_model == audit.MODEL and exc.status.startswith('model_'):
                    self.use_fallback(exc.status)
                    continue
                # Усечённый ответ резерва расходует попытку, но не уходит в суд.
                if exc.status == 'model_truncated':
                    return ''
                raise
            if self.active_model == audit.MODEL and not re.fullmatch(r'[0-9]{5}', answer):
                self.use_fallback('invalid_answer')
                continue
            return answer

    def skip(self, status):
        self.used = True
        self.value['status'] = status
        if self.last_search:
            self.value['last_search'] = {k: v for k, v in self.last_search.items() if k != 'last_search'}

    def save_snapshot(self, health):
        if self.scope.region == 'tyumen':
            domain = self.scope.domain
            health['last_run'].setdefault('fi_captcha', {})[domain] = self.value
            previous = health.setdefault('fi_captcha_day', {}).get(domain) or {}
            last = health.setdefault('fi_captcha_last_search', {})
            journal = audit.read_day(config.PARSE_TELEMETRY_FILE, first_instance=True)
            health['fi_captcha_day'][domain] = audit.day_summary(
                [*(previous.get('searches') or []), *(journal.get('searches') or []),
                 last.get(domain), self.value], config.REGION, self.value['at'][:10], court=domain)
            if self.used and self.value['status'] not in {'skipped_today', 'skipped_retry_only'}:
                last[domain] = self.value
            return
        health['last_run']['appeal_captcha'] = self.value
        previous = health.get('appeal_captcha_day') or {}
        journal = audit.read_day(config.PARSE_TELEMETRY_FILE)
        health['appeal_captcha_day'] = audit.day_summary(
            [*(previous.get('searches') or []), *(journal.get('searches') or []),
             health.get('appeal_captcha_last_search'), self.value],
            config.REGION, self.value['at'][:10])
        if self.used and self.value['status'] not in {'skipped_today', 'skipped_retry_only'}:
            health['appeal_captcha_last_search'] = self.value

    def search(self, court):
        if self.used or not enabled_for(court) or _scope_for(court) != self.scope:
            return None
        self.used = True
        keys = {'openrouter': os.environ.get('OPENROUTER_API_KEY', '').strip()}
        remote = None
        def start_github(budget):
            nonlocal remote
            remote = github_captcha.GithubCaptchaClient()
            self.value['executor'] = 'github'
            self.checkpoint('github_waiting')
            before = time.monotonic()
            try:
                remote.start(budget)
            finally:
                self.value['github_wait_seconds'] = round(time.monotonic() - before, 3)
                self.value['github_run_id'] = remote.run_id
            keys['openrouter'] = remote

        try:
            self.github_backup = github_captcha.enabled()
            tunnel = os.environ.get('OPENROUTER_PROXY_URL') == openrouter_transport.PROXY_URL
            if self.github_backup and not (tunnel and keys['openrouter']):
                start_github(lambda: netutil.run_deadline_remaining()
                             if netutil.run_deadline_remaining() is not None else 360)
            else:
                self.value['executor'] = 'vps_tunnel' if tunnel else 'local'
        except (OSError, ValueError, KeyError, requests.RequestException):
            self.value['status'] = 'github_unavailable'
            if remote:
                remote.close()
            self.checkpoint('complete')
            return None
        if not any(keys.values()):
            self.value['status'] = 'missing_key'
            self.checkpoint('complete')
            return None
        started = time.monotonic()
        self.value['status'] = 'in_progress'

        def remaining():
            local = max(0, PILOT_SECONDS - (time.monotonic() - started))
            run = netutil.run_deadline_remaining()
            return local if run is None else min(local, run)

        try:
            for number in range(1, audit.MAX_ATTEMPTS + 1):
                _timeout(remaining)
                attempt = {'number': number, 'status': 'in_progress'}
                self.value['attempts'].append(attempt)
                attempt_start = time.monotonic()
                self.checkpoint('court_form')
                try:
                    with requests.Session() as session:
                        session.headers.update(netutil.session.headers)
                        html, request_id = _court_get(session, self.scope.form_url, remaining, 'форма',
                                                     scope=self.scope,
                                                     headers={'Cache-Control': 'no-cache'})
                        form = _Form(self.scope)
                        form.feed(html)
                        image = form.checked_image()
                        telemetry.classify_semantic(request_id, 'captcha', host=self.scope.domain)
                        answer = self.recognize(image, keys, remaining)
                        attempt['model'] = self.value['model']
                        self.checkpoint('model_returned')
                        if not re.fullmatch(r'[0-9]{5}', answer):
                            attempt['status'] = 'invalid_answer'
                            continue
                        fields = dict(form.fields)
                        # Параметры раздела фиксированы, скрытые поля не могут сменить суд/инстанцию.
                        fields.update(name='sud_delo', srv_num='1', name_op='r', delo_id=str(self.scope.delo_id),
                                      delo_table=self.scope.table, new=str(self.scope.new), case_type='0',
                                      captcha=answer, Submit='Найти', list='ON')
                        fields[self.scope.name_field] = 'Сбербанк'
                        try:
                            params = [(k, v.encode('windows-1251')) for k, v in fields.items()]
                        except UnicodeEncodeError:
                            raise _Stop('court_form', reason='field_encoding') from None
                        _timeout(remaining)
                        def submitted():
                            self.value['submissions'] += 1
                            self.checkpoint('court_submission')
                        html, request_id = _court_get(session, self.scope.origin + '/modules.php', remaining,
                                                     'выдача', on_start=submitted, params=params,
                                                     scope=self.scope, headers={'Referer': self.scope.form_url})
                        low = html.lower()
                        wrong = ('неверно указан проверочный код' in low or
                                 'неверный проверочный код' in low)
                        # is_no_data_page подавляет captcha-detector: проверяем поле отдельно.
                        challenge = bool(re.search(r'name\s*=\s*["\x27]?captcha(?:["\x27\s>])', low))
                        if wrong:
                            attempt['status'] = 'wrong_code'
                            self.use_fallback('wrong_code')
                            telemetry.classify_semantic(request_id, 'captcha', host=self.scope.domain)
                            continue
                        if is_no_data_page(html):
                            rows = []
                        elif self.scope.region == 'tyumen':
                            rows = parse_first_instance_search(html, court, keep_all_roles=True,
                                                               include_subsidiaries=True)
                        else:
                            rows = parse_search_page(html)
                        if challenge or detect_captcha_challenge(html) or not (rows or is_no_data_page(html)):
                            telemetry.classify_semantic(request_id, 'unrecognized_search', host=self.scope.domain)
                            raise _Stop('court_unrecognized')
                        if rows:
                            registry = _ResultRegistry(self.scope)
                            registry.feed(html)
                            if not registry.matches(rows):
                                telemetry.classify_semantic(request_id, 'unrecognized_search', host=self.scope.domain)
                                raise _Stop('court_unrecognized', reason='result_registry')
                        status = 'accepted' if rows else 'empty'
                        attempt['status'] = status
                        self.value.update(status=status, accepted=True, rows=len(rows))
                        telemetry.classify_semantic(request_id, 'search_ok' if rows else 'search_empty',
                                                    host=self.scope.domain, rows=len(rows))
                        return html
                except _Stop as exc:
                    attempt['status'] = exc.status
                    if (self.github_backup and remote is None and self.value['executor'] == 'vps_tunnel'
                            and self.route_failure(exc) and number < audit.MAX_ATTEMPTS):
                        self.value['route_fallback_reason'] = exc.status
                        try:
                            start_github(remaining)
                        except (OSError, ValueError, KeyError, requests.RequestException):
                            raise _Stop('github_unavailable') from None
                        # Start a fresh court session after waiting for the backup runner.
                        continue
                    if exc.reason:
                        attempt['reason'] = exc.reason
                    if exc.http_status is not None:
                        attempt['http_status'] = exc.http_status
                    raise
                finally:
                    attempt['seconds'] = round(time.monotonic() - attempt_start, 3)
                    self.checkpoint('attempt_finished')
            self.value['status'] = 'attempts_exhausted'
        except _Stop as exc:
            self.value['status'] = exc.status
            if exc.reason:
                self.value['reason'] = exc.reason
        finally:
            if remote:
                remote.close()
            self.value['seconds'] = round(time.monotonic() - started, 3)
            self.checkpoint('complete')
        return None
