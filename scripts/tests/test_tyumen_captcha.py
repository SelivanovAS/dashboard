"""Выбор судов Тюмени, независимые лимиты, оба трека и отчёт без сети."""
import ast
from copy import deepcopy
from dataclasses import replace
import inspect
import json
from pathlib import Path
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

import pytest

from court_monitor import appeal_captcha as pilot, captcha_audit as audit, config, runs
from court_monitor import technical_report as report
from court_monitor.regions import get_region
from .test_appeal_captcha_pilot import env as transport_env, response, model, FORM, EMPTY


ALL_COURTS = get_region('tyumen').first_instance_courts
ORIGINAL = {'leninsky--tum.sudrf.ru', 'kalininsky--tum.sudrf.ru', 'tobolskygor--tum.sudrf.ru'}
COURTS = tuple(c for c in ALL_COURTS if c.domain in ORIGINAL)
OTHER = tuple(c for c in ALL_COURTS if c.domain not in ORIGINAL)
FI_FORM = (FORM.replace('value="5"', 'value="1540005"').replace('g2_case', 'g1_case')
           .replace('name="new" value="1540005"', 'name="new" value="0"')
           .replace('action="modules.php"', 'action=""'))
RESULT = ('<table><tr><th>№ дела</th><th>Дата поступления</th><th>Стороны</th></tr>'
          '<tr><td><a href="/modules.php?name=sud_delo&amp;name_op=case&amp;delo_id=1540005&amp;new=0'
          '&amp;case_id=7&amp;case_uid=abcdef">2-7/2026</a></td><td>06.12.2026</td>'
          '<td>ИСТЕЦ(ЗАЯВИТЕЛЬ): Иванов ОТВЕТЧИК: Сбербанк</td></tr>'
          '<tr><td><a href="/modules.php?name=sud_delo&amp;name_op=case&amp;delo_id=1540005&amp;new=0'
          '&amp;case_id=8&amp;case_uid=abcdee">2-8/2026</a></td><td>06.12.2026</td>'
          '<td>ИСТЕЦ(ЗАЯВИТЕЛЬ): Сбербанк ОТВЕТЧИК: Петров</td></tr></table>')


@pytest.fixture
def env(transport_env, monkeypatch):
    monkeypatch.setattr(config, 'REGION', 'tyumen')
    monkeypatch.setenv('TYUMEN_FI_CAPTCHA_ENABLED', '1')
    monkeypatch.delenv('TYUMEN_FI_CAPTCHA_COURTS', raising=False)
    return transport_env


def attempt(env, html=RESULT, form=FI_FORM):
    env.pending.extend([('GET', response(form)), ('POST', model()), ('GET', response(html))])


@pytest.mark.parametrize('region', ['hmao', 'tyumen', 'sverdlovsk_yanao', 'bashkortostan'])
def test_flags_allow_only_own_region_and_exact_sections(env, monkeypatch, region):
    monkeypatch.setattr(config, 'REGION', region)
    expected = [get_region('hmao').appeal_courts[0]] if region == 'hmao' else list(COURTS) if region == 'tyumen' else []
    for territory in ('hmao', 'tyumen', 'sverdlovsk_yanao', 'bashkortostan'):
        cfg = get_region(territory)
        for c in (*cfg.first_instance_courts, *cfg.appeal_courts, *cfg.presidium_courts, cfg.cassation_court):
            assert pilot.enabled_for(c) == (c in expected)
    assert not env.calls


@pytest.mark.parametrize('changes', [dict(srv_num=2), dict(enabled=False), dict(delo_id=5),
    dict(court_type='appeal'), dict(source='casebook'), dict(new_param=5),
    dict(delo_table='g2_case'), dict(name_field='G2_PARTS__NAMESS')])
def test_other_section_and_overrides_are_not_enabled(env, changes):
    c = replace(COURTS[0], **changes)
    assert not pilot.enabled_for(c)
    assert pilot.Pilot(court=COURTS[0]).search(c) is None
    assert not env.calls


@pytest.mark.parametrize('flag', ['', '0', 'true'])
def test_tyumen_needs_its_own_explicit_flag(env, monkeypatch, flag):
    monkeypatch.setenv('TYUMEN_FI_CAPTCHA_ENABLED', flag)
    assert not any(pilot.enabled_for(c) for c in COURTS)


def test_unselected_courts_never_contact_court_or_model(env):
    assert len(ALL_COURTS) == 24 and len(OTHER) == 21
    for c in OTHER:
        p = pilot.Pilot(court=c)
        assert p.search(c) is None and not p.used
    assert not env.calls and not env.sessions


@pytest.mark.parametrize('court', ALL_COURTS, ids=lambda c: c.domain)
def test_each_court_preserves_session_and_first_instance_parameters(env, court, monkeypatch):
    monkeypatch.setenv('TYUMEN_FI_CAPTCHA_COURTS', court.domain)
    assert [c for c in ALL_COURTS if pilot.enabled_for(c)] == [court]
    attempt(env)
    p = pilot.Pilot(court=court)
    assert p.search(court) == RESULT
    assert p.search(court) is None
    form, ocr, result = env.calls
    assert urlsplit(form[1]).netloc == court.domain.replace('--', '.')
    assert form[3] is result[3] and ocr[3] is not form[3]
    assert parse_qs(urlsplit(form[1]).query)['new'] == ['0']
    sent = {k: v.decode('windows-1251') for k, v in result[2]['params']}
    assert {k: sent[k] for k in ('delo_id', 'delo_table', 'new', 'srv_num', 'G1_PARTS__NAMESS', 'captcha')} == {
        'delo_id': '1540005', 'delo_table': 'g1_case', 'new': '0', 'srv_num': '1',
        'G1_PARTS__NAMESS': 'Сбербанк', 'captcha': '00444'}
    assert p.value['accepted'] and p.value['rows'] == 2
    assert p.value['court'] == court.domain and p.value['region'] == 'tyumen'
    assert audit.court_label(p.value) == court.name
    stored = json.loads((env.path / ('fi_captcha_' + court.domain + '_last_search.json')).read_text())
    assert stored['status'] == 'accepted'
    assert '00444' not in json.dumps(stored) and 'private-' not in json.dumps(stored)


def test_pilot_cannot_be_reused_for_another_court(env):
    p = pilot.Pilot(court=COURTS[0])
    assert p.search(COURTS[1]) is None and not env.calls and not p.used


def test_fi_result_links_may_omit_default_new_zero(env):
    html = RESULT.replace('&amp;new=0', '')
    attempt(env, html)
    p = pilot.Pilot(court=COURTS[0])
    assert p.search(COURTS[0]) == html
    assert p.value['accepted'] and p.value['rows'] == 2


@pytest.mark.parametrize('bad', [
    FI_FORM.replace('value="1540005"', 'value="5"'),
    FI_FORM.replace('value="0"', 'value="5"'),
    FI_FORM.replace('action=""', 'action="https://kalininsky.tum.sudrf.ru/modules.php"'),
    FI_FORM.replace('</form>', '<input type="hidden" name="srv_num" value="2"></form>'),
])
def test_wrong_court_or_section_stops_before_model(env, bad):
    env.pending.append(('GET', response(bad)))
    p = pilot.Pilot(court=COURTS[0])
    assert p.search(COURTS[0]) is None
    assert p.value['status'] == 'court_form' and p.value['model_calls'] == 0


@pytest.mark.parametrize('bad', [
    RESULT.replace('delo_id=1540005', 'delo_id=5'),
    RESULT.replace('new=0', 'new=5'),
    RESULT.replace('/modules.php?', 'https://kalininsky.tum.sudrf.ru/modules.php?'),
    RESULT.replace('name_op=case', 'name_op=case&amp;srv_num=2'),
])
def test_wrong_result_cannot_enter_intake(env, bad):
    attempt(env, bad)
    p = pilot.Pilot(court=COURTS[0])
    assert p.search(COURTS[0]) is None
    assert p.value['reason'] == 'result_registry' and not p.value['accepted']


def test_attempt_budget_is_independent_for_each_court(env):
    pilots = []
    for c in COURTS:
        for _ in range(3):
            attempt(env, 'Неверно указан проверочный код' + FI_FORM)
        p = pilot.Pilot(court=c)
        assert p.search(c) is None
        assert len(p.value['attempts']) == p.value['submissions'] == p.value['model_calls'] == 3
        assert p.value['status'] == 'attempts_exhausted'
        pilots.append(p)
    assert len(env.calls) == 27
    assert len(audit.read_day(config.PARSE_TELEMETRY_FILE, first_instance=True)['searches']) == 3


def run_fi_loop(pilots, *, retry=False, skipped=(), courts=COURTS):
    tree = ast.parse(Path(inspect.getfile(runs)).read_text())
    main = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'main_json')
    loop = deepcopy(next(n for n in main.body if isinstance(n, ast.For)
                         and ast.unparse(n.target) == '(court_idx, court)'))
    # Исполняем реальный поиск и разделение ролей до изменения картотеки.
    end = next(i for i, n in enumerate(loop.body)
               if isinstance(n, ast.Expr) and ast.unparse(n).startswith('fi_results_by_court.append'))
    loop.body = loop.body[:end + 1]
    searches = pilot.Searches({})
    searches.pilots = {p.scope.key: p for p in pilots.values()}
    state = dict(vars(runs), intake_courts=list(courts), enabled_courts=list(courts),
        captcha_searches=searches, retry_only=retry, queue_only_courts=[],
        search_skip_keys={runs.fi_health_key(c) for c in skipped}, fi_search_skipped_today=0,
        health_obs={}, health_labels={}, health_captcha={}, fi_results_by_court=[],
        consume_bank_candidates=Mock(), polite_delay=Mock(), mark_last_fetch_semantic=Mock(),
        fetch_page=Mock(side_effect=AssertionError('Обычный поиск не открывает капчу')),
        card_breaker_note_failure=Mock(side_effect=AssertionError('OCR не закрывает карточки')))
    exec(compile(ast.Module(body=[loop], type_ignores=[]), '<fi search>', 'exec'), state)
    return state


def test_main_search_feeds_both_tracks_and_deduplicates_court(env):
    attempt(env)
    c = COURTS[0]
    p = pilot.Pilot(court=c)
    state = run_fi_loop({c.domain: p}, courts=(c, c))
    assert len(state['fi_results_by_court']) == 1
    assert state['fi_results'][0]['case_number'] == '2-7/2026'
    assert state['bank_rows'][0]['case_number'] == '2-8/2026'
    assert state['health_obs'][runs.fi_health_key(c)] == 2
    assert report.load()['fi_captcha'][c.domain]['accepted']
    assert len(env.calls) == 3


@pytest.mark.parametrize('flag,selection,expected', [
    ('1', None, COURTS), ('0', None, ()),
    ('1', ','.join(c.domain for c in ALL_COURTS), ALL_COURTS),
    ('1', ','.join(c.domain for c in (*COURTS, OTHER[0])),
     tuple(c for c in ALL_COURTS if c in COURTS or c == OTHER[0])),
    ('0', OTHER[0].domain, ()), ('1', '', ()), ('1', '*', ()),
    ('1', COURTS[0].domain + ',unknown--tum.sudrf.ru', ()),
    ('1', COURTS[0].domain + ',oblsud--tum.sudrf.ru', ()),
    ('1', COURTS[0].domain + ',oblsud--hmao.sudrf.ru', ()),
    ('1', COURTS[0].domain + ',' + COURTS[0].domain, ()),
])
def test_main_selects_only_allowed_courts(env, monkeypatch, flag, selection, expected):
    monkeypatch.setenv('TYUMEN_FI_CAPTCHA_ENABLED', flag)
    if selection is not None:
        monkeypatch.setenv('TYUMEN_FI_CAPTCHA_COURTS', selection)
    tree = ast.parse(Path(inspect.getfile(runs)).read_text())
    main = next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == 'main_json')
    names = {'captcha_searches', 'enabled_courts'}
    statements = [n for n in main.body if (
        isinstance(n, ast.Assign) and any(isinstance(t, ast.Name) and t.id in names for t in n.targets)
        or isinstance(n, ast.AugAssign) and isinstance(n.target, ast.Name) and n.target.id == 'enabled_courts')]
    state = dict(vars(runs), FIRST_INSTANCE_COURTS=get_region('tyumen').first_instance_courts,
                 load_parse_health=lambda: {}, courts_for_search=lambda: [])
    exec(compile(ast.Module(body=statements, type_ignores=[]), '<fi selection>', 'exec'), state)
    assert state['enabled_courts'] == list(expected)
    assert {p.scope.domain for p in state['captcha_searches'].pilots.values()} == {c.domain for c in expected}
    assert not env.calls


@pytest.mark.parametrize('retry', [True, False])
def test_retry_and_daily_skip_preserve_other_courts(env, retry):
    pilots = {c.domain: pilot.Pilot(court=c) for c in COURTS}
    if not retry:
        attempt(env)
        attempt(env)
    state = run_fi_loop(pilots, retry=retry, skipped=COURTS[:1])
    assert pilots[COURTS[0].domain].value['status'] == ('skipped_retry_only' if retry else 'skipped_today')
    assert len(env.calls) == (0 if retry else 6)
    assert runs.fi_health_key(COURTS[0]) not in state['health_obs']


def test_model_failure_does_not_close_card_breaker_or_stop_next_court(env, monkeypatch):
    env.pending.extend([('GET', response(FI_FORM)), ('POST', response(code=429)), ('POST', response(code=429))])
    attempt(env)
    monkeypatch.setattr(config, 'FETCH_DIAG', {'kind': 'portal_placeholder'})
    pilots = {c.domain: pilot.Pilot(court=c) for c in COURTS[:2]}
    state = run_fi_loop(pilots, courts=COURTS[:2])
    assert state['health_obs'][runs.fi_health_key(COURTS[0])] is None
    assert state['health_obs'][runs.fi_health_key(COURTS[1])] == 2
    state['consume_bank_candidates'].assert_called_once_with(COURTS[0], [], '[1/2]')


def test_three_reports_survive_same_timestamp_and_skip_without_mixing_courts(env, monkeypatch):
    health = {'last_run': {}}
    pilots = [pilot.Pilot(court=c) for c in COURTS]
    stamp = pilots[0].value['at']
    for p, c in zip(pilots, COURTS):
        p.value['at'] = stamp
        attempt(env)
        p.search(c)
        p.save_snapshot(health)
    journal = audit.read_day(config.PARSE_TELEMETRY_FILE, first_instance=True)
    assert len(journal['searches']) == 3
    assert set(health['fi_captcha_last_search']) == ORIGINAL
    for p, c in zip(pilots, COURTS):
        later = pilot.Pilot(p.value, court=c)
        later.skip('skipped_today')
        later.save_snapshot(health)
        assert health['fi_captcha_day'][c.domain]['model_calls'] == 1
        assert not audit.action(later.value)
    wrong = pilot.Pilot(pilots[0].value, court=COURTS[1])
    assert not wrong.last_search
    health['last_run'].update(at=stamp, cards_read_today=1, cards_planned_today=1)
    Path(config.PARSE_HEALTH_PATH).write_text(json.dumps(health))
    snapshot = report.parser_snapshot(stamp[:10])
    assert len(snapshot['fi_captcha']) == 3
    assert {x['domain'] for x in snapshot['manual_sources']} == {c.domain for c in OTHER}
    value = {'region': 'tyumen', 'date': stamp[:10], 'parser': snapshot}
    for compact in (True, False):
        rendered = report.render(value, compact=compact)
        for c in COURTS:
            assert c.name in rendered
        assert 'апелляция суда ХМАО' not in rendered
    assert 'fi_captcha' not in report.parser_snapshot('2000-01-01')
    monkeypatch.setattr(config, 'REGION', 'hmao')
    assert 'fi_captcha' not in report.parser_snapshot(stamp[:10])
