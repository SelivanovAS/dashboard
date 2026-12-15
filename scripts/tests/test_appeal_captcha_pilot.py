"""Пилот без сети: территория, три попытки, API/суд и передача в обычный поиск."""
import ast
import base64
from contextlib import contextmanager
from dataclasses import replace
import inspect
import json
from pathlib import Path
from urllib.parse import parse_qs, urlsplit
from types import SimpleNamespace

import pytest
import requests

from court_monitor import appeal_captcha as pilot, captcha_audit, config, runs
from court_monitor import technical_report as report
from court_monitor.regions import get_region

COURT = get_region('hmao').appeal_courts[0]
IMAGE = base64.b64encode(b'\x89PNG\r\n\x1a\nsynthetic-image').decode()
FORM = ('<form name="calform" method="get" action="modules.php">'
        '<input type="hidden" name="delo_id" value="5">'
        '<input type="hidden" name="delo_table" value="g2_case">'
        '<input type="hidden" name="new" value="5">'
        '<input type="hidden" name="captchaid" value="private-form-token">'
        '<input name="captcha"><img src="data:image/png;base64,' + IMAGE + '"></form>')
WRONG = 'Неверно указан проверочный код' + FORM
EMPTY = 'Данных по запросу не обнаружено'
RESULT = ('<table><tr><th>№ дела</th><th>Дата поступления</th><th>Стороны</th></tr>'
          '<tr><td><a href="/modules.php?name=sud_delo&amp;name_op=case&amp;delo_id=5&amp;new=5'
          '&amp;case_id=7&amp;case_uid=abcdef">33-7/2026</a></td><td>10.10.2026</td>'
          '<td>ИСТЕЦ(ЗАЯВИТЕЛЬ): Иванов ОТВЕТЧИК: Сбербанк</td></tr></table>')


def response(text='', code=200, body=None):
    return SimpleNamespace(status_code=code, content=text.encode('windows-1251'), json=lambda: body)


def model(answer='00444', **changes):
    body = {'choices': [{'message': {'content': answer}}],
            'usage': {'prompt_tokens': 137, 'completion_tokens': 4, 'cost': 0.000023}}
    body.update(changes)
    return response(body=body)


@pytest.fixture
def env(monkeypatch, tmp_path):
    monkeypatch.delenv('CAPTCHA_COURTS', raising=False)
    monkeypatch.setenv('HMAO_APPEAL_CAPTCHA_ENABLED', '1')
    monkeypatch.setenv('CLOUDRU_API_KEY', 'private-test-key')
    monkeypatch.setenv('OPENROUTER_API_KEY', 'private-openrouter-key')
    monkeypatch.setenv('TECHNICAL_REPORT_PATH', str(tmp_path / 'report.json'))
    monkeypatch.setenv('DEFER_TECHNICAL_REPORT', '1')
    monkeypatch.setattr(config, 'REGION', 'hmao')
    monkeypatch.setattr(config, 'PARSE_HEALTH_PATH', str(tmp_path / 'health.json'))
    monkeypatch.setattr(config, 'PARSE_TELEMETRY_FILE', str(tmp_path / 'parse_telemetry.json'))
    monkeypatch.setattr(pilot.netutil, 'run_deadline_remaining', lambda: None)
    @contextmanager
    def slot(*args, **kwargs):
        yield True
    monkeypatch.setattr(pilot.host_throttle, 'request_slot', slot)
    calls, pending, sessions = [], [], []

    class Session:
        def __init__(self):
            self.headers = {}
            sessions.append(self)

        def __enter__(self):
            return self

        def __exit__(self, *args):
            pass

        def request(self, method, url, **kwargs):
            calls.append((method, url, kwargs, self))
            expected, result = pending.pop(0)
            assert expected == method
            assert kwargs['allow_redirects'] is False
            assert sum(kwargs['timeout']) <= pilot.PILOT_SECONDS
            if isinstance(result, Exception):
                raise result
            return result

        def get(self, url, **kwargs):
            return self.request('GET', url, **kwargs)

        def post(self, url, **kwargs):
            return self.request('POST', url, **kwargs)

    monkeypatch.setattr(pilot.requests, 'Session', Session)
    return SimpleNamespace(calls=calls, pending=pending, sessions=sessions, path=tmp_path)


def attempt(env, answer='00444', html=RESULT):
    env.pending.extend([('GET', response(FORM)), ('POST', model(answer)), ('GET', response(html))])


@pytest.mark.parametrize('region', ['hmao', 'sverdlovsk_yanao', 'bashkortostan', 'tyumen'])
def test_only_hmao_appeal_even_if_flag_leaks_to_other_region(env, monkeypatch, region):
    monkeypatch.setattr(config, 'REGION', region)
    for territory in ['hmao', 'sverdlovsk_yanao', 'bashkortostan', 'tyumen']:
        cfg = get_region(territory)
        for court in (*cfg.appeal_courts, *cfg.first_instance_courts, *cfg.presidium_courts, cfg.cassation_court):
            assert pilot.enabled_for(court) == (region == territory == 'hmao' and court == COURT)
            if not pilot.enabled_for(court):
                assert pilot.Pilot().search(court) is None
    assert env.calls == []


@pytest.mark.parametrize('changes', [{'delo_id': 2800001}, {'court_type': 'first_instance'},
    {'enabled': False}, {'srv_num': 2}, {'source': 'casebook'}, {'domain': 'example.invalid'}])
def test_pinned_scope(env, changes):
    assert not pilot.enabled_for(replace(COURT, **changes))


@pytest.mark.parametrize('flag', ['', '0', 'true'])
def test_off_by_default(env, monkeypatch, flag):
    monkeypatch.setenv('HMAO_APPEAL_CAPTCHA_ENABLED', flag)
    assert pilot.Pilot().search(COURT) is None
    assert not env.calls


def test_missing_key_does_not_fetch_court(env, monkeypatch):
    monkeypatch.delenv('CLOUDRU_API_KEY')
    monkeypatch.delenv('OPENROUTER_API_KEY')
    p = pilot.Pilot()
    assert p.search(COURT) is None
    assert p.value['status'] == 'missing_key' and not env.calls


def test_github_ready_before_fresh_form_and_no_local_model_key(env, monkeypatch):
    monkeypatch.delenv('OPENROUTER_API_KEY')
    events = []
    class Remote:
        run_id = 123
        def start(self, remaining):
            assert not env.calls
            events.append('ready')
        def post(self, payload, timeout):
            assert events == ['ready'] and len(env.calls) == 1
            assert payload['messages'][0]['content'][1]['image_url']['url'].endswith(IMAGE)
            events.append('model')
            return model()
        def close(self):
            events.append('closed')
    monkeypatch.setattr(pilot.github_captcha, 'enabled', lambda: True)
    monkeypatch.setattr(pilot.github_captcha, 'GithubCaptchaClient', Remote)
    env.pending.extend([('GET', response(FORM)), ('GET', response(RESULT))])
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    assert events == ['ready', 'model', 'closed']
    assert env.calls[0][3] is env.calls[1][3]
    assert p.value['executor'] == 'github' and p.value['github_run_id'] == 123
    assert p.value['accepted'] and p.value['model_calls'] == 1


def test_github_unavailable_does_not_fetch_captcha_or_use_old_tunnel(env, monkeypatch):
    closed = []
    class Remote:
        run_id = 456
        def start(self, remaining):
            raise requests.Timeout()
        def close(self):
            closed.append(True)
    monkeypatch.setattr(pilot.github_captcha, 'enabled', lambda: True)
    monkeypatch.setattr(pilot.github_captcha, 'GithubCaptchaClient', Remote)
    p = pilot.Pilot()
    assert p.search(COURT) is None
    assert p.value['status'] == 'github_unavailable'
    assert not env.calls and closed == [True]


def test_tunnel_preferred_when_github_is_enabled(env, monkeypatch):
    monkeypatch.setenv('OPENROUTER_PROXY_URL', pilot.openrouter_transport.PROXY_URL)
    monkeypatch.setattr(pilot.github_captcha, 'enabled', lambda: True)
    class UnexpectedRunner:
        def __init__(self):
            pytest.fail('unexpected runner')
    monkeypatch.setattr(pilot.github_captcha, 'GithubCaptchaClient', UnexpectedRunner)
    attempt(env)
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    assert p.value['executor'] == 'vps_tunnel'
    assert env.calls[1][2]['proxies']['https'] == pilot.openrouter_transport.PROXY_URL


def test_tunnel_failure_retries_on_github_with_fresh_form(env, monkeypatch):
    monkeypatch.setenv('OPENROUTER_PROXY_URL', pilot.openrouter_transport.PROXY_URL)
    monkeypatch.setattr(pilot.github_captcha, 'enabled', lambda: True)
    class Remote:
        run_id = 437
        def start(self, remaining):
            assert [c[0] for c in env.calls] == ['GET', 'POST']
        def post(self, payload, timeout):
            assert payload['model'] == pilot.audit.MODEL
            return model()
        def close(self):
            pass
    monkeypatch.setattr(pilot.github_captcha, 'GithubCaptchaClient', Remote)
    env.pending.extend([('GET', response(FORM)), ('POST', requests.ConnectionError()),
                        ('GET', response(FORM)), ('GET', response(RESULT))])
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    assert p.value['executor'] == 'github' and p.value['route_fallback_reason'] == 'model_network'
    assert p.value['model_calls'] == 2 and p.value['submissions'] == 1
    assert env.calls[0][3] is not env.calls[2][3]


def test_two_rejections_then_success_fresh_cookies_fallback_and_no_fourth_attempt(env):
    attempt(env, html=WRONG)
    attempt(env, html=WRONG)
    attempt(env)
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    assert p.search(COURT) is None
    assert p.value['status'] == 'accepted' and p.value['rows'] == 1
    assert p.value['model_calls'] == p.value['submissions'] == 3
    assert [x['status'] for x in p.value['attempts']] == ['wrong_code', 'wrong_code', 'accepted']
    assert p.value['estimated_rub'] == 0
    assert p.value['usage_complete']
    assert p.value['reported_usd'] == pytest.approx(3 * 0.000023)
    assert p.value['usd_cost_complete']
    for i in (0, 3, 6):
        capture, inference, submit = env.calls[i:i+3]
        assert capture[3] is submit[3] and inference[3] is not capture[3]
        assert capture[1] == pilot.FORM_URL and submit[1] == pilot.ORIGIN + '/modules.php'
        params = dict(submit[2]['params'])
        assert params['captcha'] == b'00444'  # Ведущие нули и повторы не меняются.
        assert params['G2_PARTS__NAMESS'] == 'Сбербанк'.encode('windows-1251')
        assert params['delo_id'] == b'5' and params['delo_table'] == b'g2_case'
        assert params['list'] == b'ON'
        assert 'Authorization' not in submit[2]['headers']
        payload = inference[2]['json']
        expected_model = captcha_audit.MODEL if i == 0 else captcha_audit.FALLBACK_MODEL
        assert payload['model'] == expected_model and payload['temperature'] == 0
        assert payload['max_tokens'] == (64 if i == 0 else 512)
        assert payload['messages'][0]['content'][1]['image_url']['url'].endswith(IMAGE)
        provider = 'openrouter'
        assert inference[1] == pilot.ENDPOINTS[provider]
        expected_key = 'private-openrouter-key'
        assert inference[2]['headers']['Authorization'] == 'Bearer ' + expected_key
    assert len({id(env.calls[i][3]) for i in (0, 3, 6)}) == 3
    saved = json.dumps(p.value)
    for secret in ('00444', IMAGE, 'private-test-key', 'private-openrouter-key', 'private-form-token'):
        assert secret not in saved


def test_exactly_three_wrong_codes(env):
    for _ in range(3):
        attempt(env, html=WRONG)
    p = pilot.Pilot()
    assert p.search(COURT) is None
    assert p.value['status'] == 'attempts_exhausted'
    assert len(env.calls) == 9 and p.value['submissions'] == 3
    assert not p.value['accepted']


def test_invalid_output_never_submitted_and_still_counts_against_three(env):
    env.pending.extend([('GET', response(FORM)), ('POST', model('UNKNOWN')), ('POST', model('UNKNOWN'))])
    for answer in ('123456', 'code 12345'):
        env.pending.extend([('GET', response(FORM)), ('POST', model(answer))])
    p = pilot.Pilot()
    assert p.search(COURT) is None
    assert p.value['model_calls'] == 4 and p.value['submissions'] == 0
    assert len(env.calls) == 7 and p.value['status'] == 'attempts_exhausted'
    assert [c[2]['json']['model'] for c in env.calls if c[0] == 'POST'] == [
        captcha_audit.MODEL, *[captcha_audit.FALLBACK_MODEL] * 3]


@pytest.mark.parametrize('reply,status', [(response(code=429), 'model_http'),
    (response(code=504), 'model_http'), (requests.Timeout('private-url'), 'model_timeout'),
    (requests.ConnectionError('private-key'), 'model_network'), (response(body={}), 'model_response')])
def test_both_model_errors_stop_without_spending_three_attempts(env, reply, status):
    env.pending.extend([('GET', response(FORM)), ('POST', response(code=404)), ('POST', reply)])
    p = pilot.Pilot()
    assert p.search(COURT) is None
    assert p.value['status'] == status and p.value['model_calls'] == 2
    assert p.value['submissions'] == 0 and not p.value['usage_complete']
    assert 'private-' not in json.dumps(p.value)


@pytest.mark.parametrize('reply,status', [
    (response(code=404), 'model_http'), (response(code=429), 'model_http'),
    (response(code=503), 'model_http'), (response(code=401), 'model_http'),
    (requests.Timeout('private-key'), 'model_timeout'),
    (requests.ConnectionError('private-url'), 'model_network'),
    (response(body={}), 'model_response'), (model(None), 'model_response'),
    (model('UNKNOWN'), 'invalid_answer'), (model(''), 'invalid_answer'),
    (model('12345', choices=[{'message': {'content': '12345'}, 'finish_reason': 'length'}]), 'model_truncated'),
])
def test_primary_failure_automatically_uses_nemotron_on_same_image(env, reply, status):
    env.pending.extend([('GET', response(FORM)), ('POST', reply),
                        ('POST', model('00444')), ('GET', response(RESULT))])
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    assert p.value['accepted'] and p.value['model_calls'] == 2 and p.value['submissions'] == 1
    assert len(p.value['attempts']) == 1 and not env.pending
    assert p.value['fallback_used'] and p.value['fallback_reason'] == status
    first, second = [c[2]['json'] for c in env.calls if c[0] == 'POST']
    assert (first['model'], second['model']) == (captcha_audit.MODEL, captcha_audit.FALLBACK_MODEL)
    assert (first['max_tokens'], second['max_tokens']) == (64, 512)
    assert first['messages'] == second['messages']
    assert [r['status'] for r in p.value['model_requests']] == [status, 'answer_received']
    rendered = '\n'.join(captcha_audit.lines(p.value))
    assert f'Резерв {captcha_audit.FALLBACK_MODEL} использован' in rendered
    saved = json.loads((env.path / 'appeal_captcha_last_search.json').read_text())
    assert saved == p.value
    for secret in ('00444', IMAGE, 'private-test-key', 'private-openrouter-key', 'private-form-token', 'private-url'):
        assert secret not in json.dumps(saved) and secret not in rendered


def test_primary_success_never_spends_a_fallback_call(env):
    attempt(env)
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    assert p.value['model'] == captcha_audit.MODEL and not p.value['fallback_used']
    assert p.value['model_calls'] == 1 and len(env.calls) == 3


def test_unavailable_primary_is_not_retried_within_search_and_resets_next_search(env):
    env.pending.extend([('GET', response(FORM)), ('POST', response(code=404)),
                        ('POST', model()), ('GET', response(WRONG))])
    attempt(env, html=WRONG)
    attempt(env)
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    assert p.value['model_calls'] == 4 and p.value['submissions'] == 3
    assert [r['model'] for r in p.value['model_requests']] == [
        captcha_audit.MODEL, *[captcha_audit.FALLBACK_MODEL] * 3]
    assert not p.value['usage_complete']  # Цена HTTP 404 не объявляется нулевой.
    assert p.value['estimated_rub'] == 0
    assert p.value['reported_usd'] == pytest.approx(3 * 0.000023)
    attempt(env)
    next_search = pilot.Pilot()
    assert next_search.search(COURT) == RESULT
    assert next_search.value['model'] == captcha_audit.MODEL
    assert not next_search.value['fallback_used']


def test_deadline_after_primary_error_prevents_fallback_request(env, monkeypatch):
    monkeypatch.setattr(pilot.netutil, 'run_deadline_remaining', lambda: 0 if len(env.calls) >= 2 else 60)
    env.pending.extend([('GET', response(FORM)), ('POST', response(code=404))])
    p = pilot.Pilot()
    assert p.search(COURT) is None and p.value['status'] == 'deadline'
    assert p.value['model_calls'] == 1 and not p.value['fallback_used']
    assert p.value['submissions'] == 0 and len(env.calls) == 2


def test_truncated_fallback_never_submitted_even_if_it_contains_five_digits(env):
    truncated = model(choices=[{'message': {'content': '00444'}, 'finish_reason': 'length'}])
    env.pending.extend([('GET', response(FORM)), ('POST', response(code=404)), ('POST', truncated)])
    for _ in range(2):
        env.pending.extend([('GET', response(FORM)), ('POST', truncated)])
    p = pilot.Pilot()
    assert p.search(COURT) is None and p.value['status'] == 'attempts_exhausted'
    assert p.value['model_calls'] == 4 and p.value['submissions'] == 0
    assert all(r['status'] == 'model_truncated' for r in p.value['model_requests'][1:])


def test_daily_audit_preserves_fallback_from_earlier_search(env):
    env.pending.extend([('GET', response(FORM)), ('POST', response(code=404)),
                        ('POST', model()), ('GET', response(RESULT))])
    first = pilot.Pilot()
    first.search(COURT)
    first.value['at'] = first.value['at'][:10] + 'T06:00:00+05:00'
    attempt(env)
    second = pilot.Pilot()
    second.search(COURT)
    second.value['at'] = first.value['at'][:10] + 'T07:00:00+05:00'
    total = captcha_audit.day_summary([first.value, second.value], 'hmao', first.value['at'][:10])
    assert total['model_calls'] == 3 and total['fallback_used']
    assert len(total['model_requests']) == 3
    assert total['estimated_rub'] == pytest.approx(first.value['estimated_rub'] + second.value['estimated_rub'])
    assert not total['usage_complete']
    rendered = '\n'.join(captcha_audit.lines(total))
    assert captcha_audit.FALLBACK_MODEL in rendered and 'HTTP 404' in rendered
    assert 'Расчёт Cloud.ru' not in rendered and 'OpenRouter' in rendered
    assert total['reported_usd'] == pytest.approx(2 * 0.000023)
    assert not total['usd_cost_complete']


@pytest.mark.parametrize('reply,status', [(response(code=302), 'court_http'),
    (response(code=503), 'court_http'), (requests.Timeout('private-url'), 'court_timeout'),
    (requests.ConnectionError('private-cookie'), 'court_network')])
def test_court_transport_stops(env, reply, status):
    env.pending.append(('GET', reply))
    p = pilot.Pilot()
    assert p.search(COURT) is None
    assert p.value['status'] == status and not p.value['model_calls']


@pytest.mark.parametrize('bad', [FORM.replace('value="5"', 'value="2800001"'),
    FORM.replace('action="modules.php"', 'action="https://example.invalid/modules.php"'),
    FORM.replace('method="get"', 'method="post"'), FORM.replace(IMAGE, 'invalid'), FORM + FORM])
def test_bad_form_never_sent_to_model(env, bad):
    env.pending.append(('GET', response(bad)))
    p = pilot.Pilot()
    assert p.search(COURT) is None and p.value['status'] == 'court_form'
    assert p.value['model_calls'] == 0


@pytest.mark.parametrize('html,status', [(EMPTY, 'empty'), (FORM, 'court_unrecognized'),
    (EMPTY + FORM, 'court_unrecognized'), ('<a href="?case_id=7">menu</a>', 'court_unrecognized')])
def test_http_200_does_not_prove_search(env, html, status):
    attempt(env, html=html)
    p = pilot.Pilot()
    p.search(COURT)
    assert p.value['status'] == status
    assert p.value['accepted'] == (status == 'empty')


def test_missing_usage_keeps_success_but_cost_is_explicitly_incomplete(env):
    env.pending.extend([('GET', response(FORM)), ('POST', model(usage=None)), ('GET', response(RESULT))])
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    assert not p.value['usage_complete']
    assert 'Стоимость неполная' in '\n'.join(captcha_audit.lines(p.value))


def test_invalid_message_with_known_usage_still_has_known_cost(env):
    env.pending.extend([('GET', response(FORM)), ('POST', model(choices=[])), ('POST', model(choices=[]))])
    p = pilot.Pilot()
    assert p.search(COURT) is None and p.value['status'] == 'model_response'
    assert p.value['usage_complete'] and p.value['reported_usd'] > 0
    assert p.value['estimated_rub'] == 0


def test_deadline_before_start_and_after_model(env, monkeypatch):
    monkeypatch.setattr(pilot.netutil, 'run_deadline_remaining', lambda: 0)
    p = pilot.Pilot()
    assert p.search(COURT) is None and not env.calls
    assert p.value['status'] == 'deadline'
    monkeypatch.setattr(pilot.netutil, 'run_deadline_remaining', lambda: 0 if len(env.calls) >= 2 else 60)
    env.pending.extend([('GET', response(FORM)), ('POST', model())])
    p = pilot.Pilot()
    assert p.search(COURT) is None and p.value['submissions'] == 0
    assert p.value['model_calls'] == 1 and p.value['status'] == 'deadline'


def test_throttle_refusal_does_not_count_as_submission(env, monkeypatch):
    @contextmanager
    def slot(*args, **kwargs):
        yield not env.calls
    monkeypatch.setattr(pilot.host_throttle, 'request_slot', slot)
    env.pending.extend([('GET', response(FORM)), ('POST', model())])
    p = pilot.Pilot()
    assert p.search(COURT) is None and p.value['status'] == 'deadline'
    assert p.value['submissions'] == 0


def run_search_loop(p, *, retry=False, skip=False):
    # Выполняем настоящий изолированный блок main_json без картотеки/доставки.
    source = ast.parse(Path(inspect.getfile(runs)).read_text())
    main = next(n for n in source.body if isinstance(n, ast.FunctionDef) and n.name == 'main_json')
    loop = next(n for n in main.body if isinstance(n, ast.For) and ast.unparse(n.target) == '(_ap_i, _ap_court)')
    seen = []
    searches = pilot.Searches({})
    if p:
        searches.pilots = {p.scope.key: p}
    env = dict(vars(runs), APPEAL_COURTS=[COURT, COURT], captcha_searches=searches, retry_only=retry,
               appeal_search_gated_now=set(), health_obs={}, health_labels={}, health_captcha={},
               search_skip_keys={runs._appeal_health_key(COURT)} if skip else set(),
               csv_existing=[], csv_active_count=0, appeal_new_cases_csv=[], appeal_fi_numbers={},
               find_new_cases=lambda rows, old: seen.extend(rows) or [])
    exec(compile(ast.Module(body=[loop], type_ignores=[]), '<appeal loop>', 'exec'), env)
    return env, seen


def test_main_loop_passes_results_to_existing_intake_and_skips_auxiliary_search(env):
    attempt(env)
    p = pilot.Pilot()
    state, rows = run_search_loop(p)
    assert [x['Номер дела'] for x in rows] == ['33-7/2026']
    assert state['health_obs'][runs._appeal_health_key(COURT)] == 1
    assert COURT.domain in state['appeal_search_gated_now']
    assert len(env.calls) == 3  # Дубль суда в реестре не даёт ещё три попытки.
    assert report.load()['appeal_captcha']['status'] == 'accepted'


@pytest.mark.parametrize('retry,skip,status', [(True, False, 'skipped_retry_only'),
    (False, True, 'skipped_today')])
def test_daily_and_retry_gates_prevent_model_and_court_calls(env, retry, skip, status):
    p = pilot.Pilot()
    state, rows = run_search_loop(p, retry=retry, skip=skip)
    assert p.value['status'] == status and not env.calls and not rows
    assert not state['health_obs']


def test_disabled_main_search_remains_disabled(env, monkeypatch):
    monkeypatch.delenv('HMAO_APPEAL_CAPTCHA_ENABLED')
    state, rows = run_search_loop(None)
    assert not rows and not env.calls and not state['health_obs']


def test_main_search_failure_never_uses_stale_fetch_diag_or_closes_card_breaker(env, monkeypatch):
    env.pending.extend([('GET', response(FORM)), ('POST', response(code=429)), ('POST', response(code=429))])
    monkeypatch.setattr(config, 'FETCH_DIAG', {'kind': 'portal_placeholder'})
    def forbidden(*args, **kwargs):
        pytest.fail('Ошибка модели не является отказом карточек суда')
    monkeypatch.setattr(runs, 'card_breaker_note_failure', forbidden)
    state, rows = run_search_loop(pilot.Pilot())
    assert state['health_obs'][runs._appeal_health_key(COURT)] is None
    assert not rows and report.load()['appeal_captcha']['status'] == 'model_http'


def test_report_survives_replay_but_not_old_date_or_foreign_region(env, monkeypatch):
    attempt(env)
    p = pilot.Pilot()
    p.search(COURT)
    date = p.value['at'][:10]
    Path(config.PARSE_HEALTH_PATH).write_text(json.dumps({'last_run': {
        'at': p.value['at'], 'cards_read_today': 1, 'cards_planned_today': 1, 'appeal_captcha': p.value}}))
    snapshot = report.parser_snapshot(date)
    assert snapshot['appeal_captcha']['searches'] == [p.value]
    assert not any(x['domain'] == COURT.domain and x['delo_id'] == 5 for x in snapshot['manual_sources'])
    value = {'region': 'hmao', 'date': date, 'parser': snapshot}
    rendered = report.render(compact=False, value=value)
    assert 'Попыток: 1 (поисков: 1)' in rendered and 'сайт принял код' in rendered
    assert captcha_audit.MODEL in rendered and 'не выписка списаний' in rendered
    assert 'private-' not in rendered
    assert 'appeal_captcha' not in report.parser_snapshot('2000-01-01')
    assert 'Капча · апелляция' not in report.render(compact=False, value=dict(value, date='2000-01-01'))
    monkeypatch.setattr(config, 'REGION', 'tyumen')
    assert 'appeal_captcha' not in report.parser_snapshot(date)
    assert 'Капча · апелляция' not in report.render(compact=False, value=dict(value, region='tyumen'))


def test_error_report_distinguishes_api_and_requires_action(env):
    env.pending.extend([('GET', response(FORM)), ('POST', response(code=504)), ('POST', response(code=504))])
    p = pilot.Pilot()
    p.search(COURT)
    value = {'region': 'hmao', 'date': p.value['at'][:10], 'appeal_captcha': p.value,
             'parser': {'status': 'complete'}, 'digest': {'status': 'ready'},
             'publication': {'pages': 'confirmed', 'data': 'confirmed'}, 'push': {'status': 'skipped'}}
    rendered = report.render(compact=False, value=value)
    assert rendered.startswith('⚠️')
    assert 'ошибка HTTP поставщика модели' in rendered and 'HTTP 504' in rendered
    assert 'проверить доступ к OpenRouter' in rendered and 'сайт отклонил код' not in rendered


def test_later_skip_retains_last_search_for_separate_delivery(env):
    attempt(env)
    original = pilot.Pilot()
    original.search(COURT)
    health = {'last_run': {}}
    original.save_snapshot(health)
    last = health['appeal_captcha_last_search']
    for status in ('skipped_today', 'skipped_retry_only'):
        later = pilot.Pilot(last)
        later.skip(status)
        later.save_snapshot(health)
        assert health['appeal_captcha_last_search'] == last
        assert health['last_run']['appeal_captcha']['model_calls'] == 0
        text = '\n'.join(captcha_audit.lines(later.value))
        assert 'Последний поиск сегодня' in text and 'попыток 1/3' in text
        assert 'сайт принял код' in text and captcha_audit.action(later.value) == ''
    assert len(env.calls) == 3
    yesterday = dict(last, at='2000-01-01T08:00:00+05:00')
    later = pilot.Pilot(yesterday)
    later.skip('skipped_retry_only')
    assert 'last_search' not in later.value


def test_last_failed_search_remains_actionable_in_retry_slot(env):
    env.pending.append(('GET', response(code=503)))
    original = pilot.Pilot()
    original.search(COURT)
    later = pilot.Pilot(original.value)
    later.skip('skipped_retry_only')
    assert captcha_audit.action(later.value)


# Структура формы, наблюдавшаяся 12.10.2026: отдельный календарь, скрытые поля,
# внешний значок, затем PNG data URI с пробелами. Токен и PNG синтетические.
OBSERVED_FORM = ('<form name="calformH"><img src="calendar.gif"></form>'
                 + FORM.replace('<input name="captcha">',
                     '<input type="hidden" name="name" value="sud_delo">'
                     '<input type="hidden" name="srv_num" value="1">'
                     '<input type="hidden" name="name_op" value="r">'
                     '<img src="/images/calendar.gif"><input name="captcha">')
                 .replace('data:image/png;base64,', 'data: image/png;base64, '))


def test_observed_form_reaches_model_and_existing_intake_without_changing_png(env):
    env.pending.extend([('GET', response(OBSERVED_FORM)), ('POST', model()),
                        ('GET', response(RESULT))])
    p = pilot.Pilot()
    state, rows = run_search_loop(p)
    assert [r['Номер дела'] for r in rows] == ['33-7/2026']
    assert p.value['accepted'] and state['health_obs'][runs._appeal_health_key(COURT)] == 1
    image_url = env.calls[1][2]['json']['messages'][0]['content'][1]['image_url']['url']
    assert image_url == 'data:image/png;base64,' + IMAGE
    assert dict(env.calls[2][2]['params'])['captchaid'] == b'private-form-token'
    saved = json.loads((env.path / 'appeal_captcha_last_search.json').read_text())
    assert saved == p.value and saved['phase'] == 'complete'
    assert saved['model_calls'] == saved['submissions'] == 1


@pytest.mark.parametrize('uri', [
    'data: image/png;base64, ' + IMAGE,
    'data:\timage/png;BASE64,\r\n' + IMAGE[:12] + '\n\t ' + IMAGE[12:],
    'DATA:IMAGE/PNG;base64,' + IMAGE,
    'data:image/png ; base64 , ' + IMAGE,
])
def test_ascii_whitespace_data_uri_keeps_exact_png(uri):
    form = pilot._Form()
    form.feed(FORM.replace('data:image/png;base64,' + IMAGE, uri))
    assert form.checked_image() == IMAGE


@pytest.mark.parametrize('bad,reason', [
    (FORM.replace('name="calform"', 'name="other"'), 'form_count'),
    (FORM + FORM, 'form_count'),
    (FORM.replace('method="get"', 'method="post"'), 'form_method'),
    (FORM.replace('action="modules.php"', 'action="https://example.invalid/modules.php"'), 'form_target'),
    (FORM.replace('value="5"', 'value="6"'), 'form_scope'),
    (FORM.replace('name="captchaid"', 'name="other"'), 'captcha_id'),
    (FORM.replace('data:image/png;base64,' + IMAGE, '/captcha.png'), 'image_missing'),
    (FORM.replace('</form>', '<img src="data:image/png;base64,' + IMAGE + '"></form>'), 'image_count'),
    (FORM.replace(IMAGE, ' ' * 200_001 + IMAGE), 'image_size'),
    (FORM.replace('image/png', 'image/jpeg'), 'image_format'),
    (FORM.replace(';base64,', ','), 'image_format'),
    (FORM.replace(IMAGE, IMAGE + '\u00a0'), 'image_base64'),
    (FORM.replace(IMAGE, '???'), 'image_base64'),
    (FORM.replace(IMAGE, base64.b64encode(b'not png').decode()), 'image_signature'),
])
def test_form_reason_is_precise_and_no_model_request(env, bad, reason):
    env.pending.append(('GET', response(bad)))
    p = pilot.Pilot()
    assert p.search(COURT) is None
    assert p.value['reason'] == p.value['attempts'][0]['reason'] == reason
    assert p.value['status'] == 'court_form' and p.value['model_calls'] == 0
    saved = json.loads((env.path / 'appeal_captcha_last_search.json').read_text())
    assert saved == p.value
    assert captcha_audit.REASONS[reason] in '\n'.join(captcha_audit.lines(saved))


def test_checkpoints_before_transport_and_after_each_attempt_are_private(env, monkeypatch):
    snapshots = []
    original = captcha_audit.persist
    def capture(value, path):
        original(value, path)
        snapshots.append(json.loads((env.path / 'appeal_captcha_last_search.json').read_text()))
    monkeypatch.setattr(captcha_audit, 'persist', capture)
    attempt(env, html=WRONG)
    attempt(env)
    p = pilot.Pilot()
    p.search(COURT)
    model_pending = [s for s in snapshots if s['phase'] == 'model_request']
    assert [s['model_calls'] for s in model_pending] == [1, 2]
    assert all(s['status'] == 'in_progress' and not s['accepted'] for s in model_pending)
    assert 'завершение и полная стоимость не подтверждены' in '\n'.join(captcha_audit.lines(model_pending[0]))
    finished = [s for s in snapshots if s['phase'] == 'attempt_finished']
    assert [s['attempts'][-1]['status'] for s in finished] == ['wrong_code', 'accepted']
    assert (env.path / 'appeal_captcha_last_search.json').stat().st_mode & 0o777 == 0o600
    for secret in ('00444', IMAGE, 'private-test-key', 'private-openrouter-key', 'private-form-token'):
        assert secret not in json.dumps(snapshots)
    assert not list(env.path.glob('.appeal-captcha-*'))


def test_retry_slot_does_not_erase_persisted_search(env):
    attempt(env)
    original = pilot.Pilot()
    original.search(COURT)
    path = env.path / 'appeal_captcha_last_search.json'
    before = path.read_bytes()
    pilot.Pilot().skip('skipped_retry_only')
    assert path.read_bytes() == before


def test_checkpoint_io_error_does_not_abort_search_or_log_secrets(env, monkeypatch, caplog):
    def refused(*args):
        raise PermissionError('private-key-and-path')
    monkeypatch.setattr(captcha_audit.os, 'replace', refused)
    attempt(env)
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT and p.value['accepted']
    assert 'Не удалось сохранить' in caplog.text and 'private-' not in caplog.text
    assert not list(env.path.glob('.appeal-captcha-*'))


@pytest.mark.parametrize('field', ['<input type="hidden" name="new" value="0">', ''])
def test_legacy_or_unidentified_registry_stops_before_model_and_intake(env, field):
    # Реальная форма без new=5 вернула new=0 и дела 2011–2012 годов.
    legacy = FORM.replace('<input type="hidden" name="new" value="5">', field)
    env.pending.append(('GET', response(legacy)))
    p = pilot.Pilot()
    state, rows = run_search_loop(p)
    assert not rows and p.value['reason'] == 'form_registry'
    assert p.value['model_calls'] == p.value['submissions'] == 0
    assert state['health_obs'][runs._appeal_health_key(COURT)] is None


def test_form_and_submission_keep_same_registry_as_normal_search(env):
    attempt(env)
    p = pilot.Pilot()
    state, rows = run_search_loop(p)
    expected = parse_qs(urlsplit(COURT.search_url()).query)
    form_query = parse_qs(urlsplit(env.calls[0][1]).query)
    submitted = {k: v.decode('windows-1251') for k, v in env.calls[2][2]['params']}
    for name in ('delo_id', 'srv_num', 'new'):
        assert form_query[name] == expected[name]
    for name in ('delo_id', 'srv_num', 'new', 'case_type', 'delo_table'):
        assert submitted[name] == expected[name][0]
    assert rows and p.value['accepted']


@pytest.mark.parametrize('query', ['&amp;new=0', '', '&amp;new=5&amp;new=0', '&amp;new='])
def test_wrong_or_missing_result_registry_never_reaches_intake(env, query):
    bad = RESULT.replace('&amp;new=5', query).replace('33-7/2026', '33-167/2012 (33-5934/2011;)')
    attempt(env, html=bad)
    p = pilot.Pilot()
    state, rows = run_search_loop(p)
    assert not rows and not p.value['accepted']
    assert p.value['reason'] == 'result_registry'
    assert p.value['model_calls'] == p.value['submissions'] == 1
    assert state['health_obs'][runs._appeal_health_key(COURT)] is None


def test_registry_guard_does_not_invent_a_case_year_cutoff(env):
    attempt(env, html=RESULT.replace('33-7/2026', '33-7/2025'))
    p = pilot.Pilot()
    state, rows = run_search_loop(p)
    assert rows[0]['Номер дела'] == '33-7/2025'
    assert p.value['accepted']


def test_only_openrouter_key_is_sufficient_for_primary_success(env, monkeypatch):
    monkeypatch.delenv('CLOUDRU_API_KEY')
    attempt(env)
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    assert p.value['provider'] == 'openrouter' and p.value['estimated_rub'] == 0
    assert p.value['model_calls'] == 1 and p.value['reported_usd'] == pytest.approx(0.000023)


def test_cloudru_key_alone_does_not_start_court_or_models(env, monkeypatch):
    monkeypatch.delenv('OPENROUTER_API_KEY')
    p = pilot.Pilot()
    assert p.search(COURT) is None
    assert p.value['status'] == 'missing_key' and not env.calls
    assert 'проверить доступ к OpenRouter' in captcha_audit.action(p.value)


def test_nemotron_free_fallback_uses_openrouter_key_and_no_cloudru(env, monkeypatch):
    monkeypatch.delenv('CLOUDRU_API_KEY')
    env.pending.extend([('GET', response(FORM)), ('POST', model('UNKNOWN')),
                        ('POST', model(usage={'prompt_tokens': 137, 'completion_tokens': 4, 'cost': 0})),
                        ('GET', response(RESULT))])
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    calls = [c for c in env.calls if c[0] == 'POST']
    assert len(calls) == 2
    assert all(c[1] == pilot.ENDPOINTS['openrouter'] for c in calls)
    assert all(c[2]['headers']['Authorization'] == 'Bearer private-openrouter-key' for c in calls)
    payload = calls[1][2]['json']
    assert payload['model'] == 'nvidia/nemotron-3.5-super-vl:free'
    assert payload['reasoning'] == {'enabled': False} and 'thinking' not in payload
    assert 'models' not in payload  # Нет скрытого перехода на платную модель.
    assert p.value['model_requests'][1]['reported_usd'] == 0
    assert p.value['reported_usd'] == pytest.approx(0.000023)
    assert p.value['usd_cost_complete'] and p.value['estimated_rub'] == 0


@pytest.mark.parametrize('cost', [None, -1, True, '0.1', float('nan'), float('inf')])
def test_unknown_openrouter_cost_is_not_a_zero_bill(env, cost):
    env.pending.extend([('GET', response(FORM)), ('POST', model(usage={
        'prompt_tokens': 137, 'completion_tokens': 4, 'cost': cost})), ('GET', response(RESULT))])
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    assert p.value['usage_complete'] and not p.value['usd_cost_complete']
    assert p.value['model_requests'][0]['reported_usd'] is None
    assert p.value['estimated_rub'] == 0
    assert 'Стоимость OpenRouter неполная' in '\n'.join(captcha_audit.lines(p.value))


def test_confirmed_zero_openrouter_cost_is_complete(env):
    env.pending.extend([('GET', response(FORM)), ('POST', model(usage={
        'prompt_tokens': 137, 'completion_tokens': 4, 'cost': 0})), ('GET', response(RESULT))])
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    assert p.value['usd_cost_complete'] and p.value['reported_usd'] == 0


def test_daily_audit_preserves_legacy_cloudru_rubles_and_new_openrouter_dollars(env):
    attempt(env)
    p = pilot.Pilot()
    p.search(COURT)
    legacy = dict(p.value, at=p.value['at'][:10] + 'T01:00:00+05:00', estimated_rub=0.05)
    for key in ('provider', 'primary_provider', 'fallback_provider', 'reported_usd', 'usd_cost_complete'):
        legacy.pop(key, None)
    legacy['model_requests'] = [{'model': captcha_audit.MODEL, 'status': 'answer_received',
        'tariff_date': '2026-10-10', 'estimated_rub': 0.05}]
    total = captcha_audit.day_summary([legacy, p.value], 'hmao', p.value['at'][:10])
    assert total['estimated_rub'] == 0.05
    assert total['reported_usd'] == pytest.approx(0.000023) and total['usd_cost_complete']
    rendered = '\n'.join(captcha_audit.lines(total))
    assert 'Cloud.ru / ' + captcha_audit.MODEL in rendered
    assert 'OpenRouter / ' + captcha_audit.MODEL in rendered
    assert '0.05000 ₽' in rendered and '$0.00002300' in rendered


def test_openrouter_checkpoint_does_not_claim_cost_before_response(env, monkeypatch):
    attempt(env)
    snapshots = []
    original = pilot.Pilot.checkpoint
    def checkpoint(self, phase):
        if phase == 'model_request':
            snapshots.append(json.loads(json.dumps(self.value)))
        original(self, phase)
    monkeypatch.setattr(pilot.Pilot, 'checkpoint', checkpoint)
    p = pilot.Pilot()
    assert p.search(COURT) == RESULT
    assert not snapshots[0]['usd_cost_complete']
    assert snapshots[0]['model_requests'][0]['reported_usd'] is None
    assert p.value['usd_cost_complete']


def test_only_model_uses_openrouter_tunnel_court_stays_direct(env, monkeypatch):
    monkeypatch.setenv('OPENROUTER_PROXY_URL', 'http://127.0.0.1:18129')
    attempt(env)
    assert pilot.Pilot().search(COURT) == RESULT
    capture, inference, submit = env.calls
    assert 'proxies' not in capture[2] and 'proxies' not in submit[2]
    assert inference[2]['proxies'] == {'http': 'http://127.0.0.1:18129', 'https': 'http://127.0.0.1:18129'}
    assert capture[3] is submit[3] and capture[3] is not inference[3]
