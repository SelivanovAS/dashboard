"""Штатный поиск, выбор, обработка ответов и отчёты четырёх территорий без сети."""
from dataclasses import replace
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from court_monitor import appeal_captcha as pilot, captcha_audit as audit, captcha_scope as scopes
from court_monitor import config, presidium_search, runs, technical_report
from court_monitor.regions import get_region
from .test_appeal_captcha_pilot import env, FORM, RESULT, response, model
from .test_tyumen_captcha import FI_FORM, RESULT as FI_RESULT, run_fi_loop

REGIONS = ('hmao', 'tyumen', 'sverdlovsk_yanao', 'bashkortostan')
CASS_RESULT = (Path(__file__).parent / 'fixtures/search_presidium_dump_hmao.html').read_text().replace('→', '&#8594;')
CASS_FORM = FORM.replace('value="5"', 'value="2800001"').replace('g2_case', 'g33_case')


def select(monkeypatch, region, raw):
    monkeypatch.setattr(config, 'REGION', region)
    monkeypatch.setenv('CAPTCHA_COURTS', raw)
    return pilot.Searches({})


def answer(env, form, result):
    env.pending.extend([('GET', response(form)), ('POST', model()), ('GET', response(result))])


@pytest.mark.parametrize('region', REGIONS)
def test_explicit_groups_in_each_registry(env, monkeypatch, region):
    catalog = scopes.registry(region)
    assert {s.section for s in catalog} == {'first_instance', 'appeal', 'cassation', 'presidium'}
    assert len({s.key for s in catalog}) == len(catalog)
    monkeypatch.delenv('HMAO_APPEAL_CAPTCHA_ENABLED')
    monkeypatch.delenv('TYUMEN_FI_CAPTCHA_ENABLED', raising=False)
    monkeypatch.setattr(config, 'REGION', region)
    assert not pilot.Searches({}).pilots
    for group in {s.group for s in catalog}:
        searches = select(monkeypatch, region, group)
        assert set(searches.pilots) == {s.key for s in catalog if s.group == group}
    assert not env.calls


@pytest.mark.parametrize('raw', ['', '*', 'tyumen:cassation:7kas.sudrf.ru',
    'hmao:appeal:unknown.sudrf.ru', 'hmao:presidium:7kas.sudrf.ru',
    'hmao:appeal:oblsud--hmao.sudrf.ru,hmao:appeal:oblsud--hmao.sudrf.ru',
    'hmao:cassation:7kas.sudrf.ru,-hmao:cassation:7kas.sudrf.ru:2',
    'hmao:cassation:7kas.sudrf.ru,-hmao:appeal:oblsud--hmao.sudrf.ru:1'])
def test_empty_or_invalid_new_selection_never_restores_legacy_flags(env, monkeypatch, raw):
    assert not select(monkeypatch, 'hmao', raw).pilots
    assert not env.calls


def test_two_sites_and_retry_share_no_success(env, monkeypatch):
    group = 'hmao:first_instance:vartovray--hmao.sudrf.ru'
    searches = select(monkeypatch, 'hmao', group)
    a, b = searches.pilots.values()
    assert a.scope.srv_num == 1 and b.scope.srv_num == 2
    assert searches.get(replace(b.scope.court, name_field='unexpected')) is None
    answer(env, FI_FORM, FI_RESULT)
    env.pending.append(('GET', response(code=502)))
    courts = [a.scope.court, b.scope.court]
    state = run_fi_loop(searches.pilots, courts=courts)
    assert state['health_obs'] == {runs.fi_health_key(courts[0]): 2, runs.fi_health_key(courts[1]): None}
    health = {'last_run': {}}
    searches.save(health)
    assert len(health['court_captcha_day']) == 2
    assert len(audit.read_day(config.PARSE_TELEMETRY_FILE, bucket='court_captcha')['searches']) == 2
    again = pilot.Searches(health)
    assert again.get(courts[0]).last_search['accepted']
    assert not again.get(courts[1]).last_search['accepted']
    form = FI_FORM.replace('</form>', '<input type="hidden" name="srv_num" value="2"></form>')
    result = FI_RESULT.replace('name_op=case', 'name_op=case&amp;srv_num=2')
    answer(env, form, result)
    state = run_fi_loop(again.pilots, courts=courts, skipped=courts[:1])
    assert state['health_obs'] == {runs.fi_health_key(courts[1]): 2}
    assert 'srv_num=2' in env.calls[-3][1] and dict(env.calls[-1][2]['params'])['srv_num'] == b'2'
    assert again.get(courts[0]).value['status'] == 'skipped_today'
    for excluded in (a, b):
        only = select(monkeypatch, 'hmao', group + ',-' + excluded.scope.key)
        assert set(only.pilots) == set(searches.pilots) - {excluded.scope.key}


@pytest.mark.parametrize('bad_form', [True, False])
def test_second_site_cannot_accept_first_site(env, monkeypatch, bad_form):
    p, = select(monkeypatch, 'sverdlovsk_yanao',
                'sverdlovsk_yanao:first_instance:zheleznodorozhny--svd.sudrf.ru').pilots.values()
    form = FI_FORM if bad_form else FI_FORM.replace('</form>', '<input type="hidden" name="srv_num" value="2"></form>')
    answer(env, form, FI_RESULT)
    assert not p.search(p.scope.court)
    assert p.value['reason'] == ('form_server' if bad_form else 'result_registry')


def test_shared_domain_reports_and_manual_reminders(env, monkeypatch):
    region = 'hmao'
    searches = select(monkeypatch, region, 'hmao:appeal:oblsud--hmao.sudrf.ru,hmao:presidium:oblsud--hmao.sudrf.ru')
    cfg = get_region(region)
    a, b = searches.get(cfg.appeal_courts[0]), searches.get(cfg.presidium_courts[0])
    answer(env, FORM, RESULT)
    assert a.search(a.scope.court)
    env.pending.append(('GET', response(code=503)))
    observed = {}
    monkeypatch.setattr(presidium_search, 'polite_delay', lambda: None)
    assert not presidium_search._search_rows(b.scope.court, set(), observed, {}, {}, b)
    assert list(observed.values()) == [None]
    health = {'last_run': {'at': a.value['at'], 'cards_read_today': 5, 'cards_planned_today': 5}}
    searches.save(health)
    Path(config.PARSE_HEALTH_PATH).write_text(json.dumps(health))
    snapshot = technical_report.parser_snapshot(a.value['at'][:10])
    assert [x['stage'] for x in snapshot['manual_sources']] == ['Президиум']
    assert snapshot['appeal_captcha']['accepted']
    assert snapshot['court_captcha'][b.scope.key]['status'] == 'court_http'
    assert not audit.scoped(a.value, region, a.value['at'][:10], scope=b.scope)
    assert not audit.scoped(b.value, region, a.value['at'][:10], scope=a.scope)


@pytest.mark.parametrize('region,section', [('bashkortostan', 'cassation'), ('hmao', 'presidium')])
def test_closed_search_uses_existing_cassation_parser_and_daily_gate(env, monkeypatch, region, section):
    scope = next(s for s in scopes.registry(region) if s.section == section)
    p = select(monkeypatch, region, scope.group).get(scope.court)
    monkeypatch.setattr(runs, 'polite_delay', Mock())
    monkeypatch.setattr(presidium_search, 'polite_delay', Mock())
    answer(env, CASS_FORM, CASS_RESULT)
    if section == 'cassation':
        key = get_region().health_cassation_keys()[0]
        html, _, skipped = runs.fetch_cassation_search(scope.court, key, set(), pilot=p)
        assert not skipped and html == CASS_RESULT
        later = pilot.Searches({}).get(scope.court)
        assert runs.fetch_cassation_search(scope.court, key, {key}, pilot=later)[2]
    else:
        obs = {}
        assert len(presidium_search._search_rows(scope.court, set(), obs, {}, {}, p)) == 4
        later = pilot.Searches({}).get(scope.court)
        assert not presidium_search._search_rows(scope.court, set(obs), {}, {}, {}, later)
    assert p.value['rows'] == 4 and len(env.calls) == 3
    assert later.value['status'] == 'skipped_today'


def test_presidium_retry_only_keeps_queue_and_does_not_start_search(env, monkeypatch):
    p, = select(monkeypatch, 'hmao', 'hmao:presidium:oblsud--hmao.sudrf.ru').pilots.values()
    assert not presidium_search.collect_presidium_finds(p.scope.court, [], [], set(), {}, {}, {},
                                                        retry_only=True, pilot=p)
    assert p.value['status'] == 'skipped_retry_only' and not env.calls


def test_shared_cassation_requires_selected_territory(env, monkeypatch):
    group = 'hmao:cassation:7kas.sudrf.ru'
    original = select(monkeypatch, 'hmao', group)
    monkeypatch.setattr(config, 'REGION', 'tyumen')
    assert not pilot.Searches({}).pilots
    assert not original.get(get_region().cassation_court)
    assert not env.calls
