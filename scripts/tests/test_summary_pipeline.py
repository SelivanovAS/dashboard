"""Регрессии потери середины, смысловых отказов, резервов и независимой очереди."""
from copy import deepcopy
import json
from datetime import datetime, timedelta, timezone

import pytest
from court_monitor import config, act_publication, runs
from court_monitor.act_preparation import prepare_act, source_hash
from court_monitor.digest import llm, summary_queue as queue
from court_monitor.parsing.act_markup import act_page_text, document_div_text

ACT = ('АПЕЛЛЯЦИОННОЕ ОПРЕДЕЛЕНИЕ\nДело № 33-700/2026\n'
       'Банк просил взыскать долг. Заёмщик ссылался на отсутствие задолженности. '
       'Коллегия проверила расчёт и платёжные документы. Платежи полностью погасили долг. '
       'Определила: решение отменить, в удовлетворении иска банка отказать.')
GOOD = 'Долг полностью погашен, что подтверждено платёжными документами. Оснований для взыскания нет.'
META = {'stage': 'appeal', 'case_number': '33-700/2026', 'court_domain': 'example.sudrf.ru'}


def test_source_accepts_only_case_numbers_confirmed_by_card_metadata():
    text = ('РЕШЕНИЕ. Дело № 2-9422/2024. ' + 'Суд исследовал доказательства. ' * 20
            + 'РЕШИЛ: В удовлетворении иска отказать.')
    meta = {'stage': 'first_instance', 'case_number': '2-716/2025',
            'court_domain': 'example.sudrf.ru'}
    assert prepare_act(text, meta).status == 'case_mismatch'
    official = dict(meta, case_number='2-716/2025 (2-9422/2024;)')
    assert prepare_act(text, official).status == 'ready'
    assert prepare_act(text.replace('2-9422/2024', '2-9999/2024'), official).status == 'case_mismatch'
    assert prepare_act(text, dict(official, source_url='https://other.sudrf.ru/act')).status == 'court_mismatch'
    assert prepare_act('86RS0004-01-2024-013180-35 ' + text,
                       dict(official, judicial_uid='86RS0004-01-2024-013180-99')).status == 'uid_mismatch'


def test_current_appeal_number_in_header_docket_list():
    text = ('УИД 03RS0028-01-2025-000279-78\n№ 2-340/2025\n'
            '(№ 33-206/2025; № 33-20652/2026)\n' + ACT.replace('33-700/2026', '33-20652/2026'))
    meta = dict(META, case_number='33-20652/2026', judicial_uid='03RS0028-01-2025-000279-78')
    assert prepare_act(text, meta).status == 'ready'
    assert prepare_act(text, dict(meta, case_number='33-999/2026')).status == 'case_mismatch'
    assert prepare_act(text, dict(meta, judicial_uid='03RS0028-01-2025-000279-99')).status == 'uid_mismatch'
    assert prepare_act(text, dict(meta, source_url='https://other.sudrf.ru/act')).status == 'court_mismatch'


@pytest.mark.parametrize('reference', [
    'Ранее рассмотрено дело 33-20652/2026.',
    '(ранее дело № 33-206/2025; теперь № 33-20652/2026)',
    'Суд исследовал материалы (№ 33-206/2025; № 33-20652/2026)',
    '(№ 33-20652/2026)',
])
def test_narrative_number_does_not_override_mismatched_header(reference):
    text = ACT.replace('33-700/2026', '33-206/2025') + '\n' + reference
    assert prepare_act(text, dict(META, case_number='33-20652/2026')).status == 'case_mismatch'


@pytest.mark.parametrize('heading', ['РЕШИЛ', 'Р Е Ш И Л', 'PЕШИЛ:', 'РЕШИЛ:'])
def test_full_act_standalone_operative_heading(heading):
    text = (('РЕШЕНИЕ. Суд исследовал доказательства. ' * 15).strip() + '\n\n' + heading
            + '\n\nВ удовлетворении исковых требований отказать в полном объёме.')
    prepared = prepare_act(text, {'stage': 'first_instance'})
    assert prepared.status == 'ready' and prepared.text == text.strip()


def test_narrative_verb_does_not_prove_complete_act():
    text = ('Истец решил обратиться в суд. ' * 30 +
            'Ответчик решил требования оспорить. Дальнейшая часть отсутствует.')
    assert prepare_act(text, {'stage': 'first_instance'}).status == 'source_incomplete'


@pytest.fixture
def setup(monkeypatch, tmp_path):
    monkeypatch.setattr(config, 'LLM_PROVIDER', 'openrouter')
    monkeypatch.setattr(config, 'ACT_SUMMARIES_PATH', str(tmp_path/'cache.json'))
    for key in ('OPENROUTER_API_KEY', 'GIGACHAT_AUTH_KEY', 'ANTHROPIC_API_KEY'):
        monkeypatch.setattr(config, key, 'test')
    for key in config.METRICS:
        if key.startswith('llm_'):
            monkeypatch.setitem(config.METRICS, key, 0)
    monkeypatch.setattr(config, 'LLM_SUMMARY_PROVIDER_FALLBACK', True)
    monkeypatch.setattr(llm.time, 'sleep', lambda _: None)
    return monkeypatch


def test_ultra_unavailable_uses_only_free_lightning_and_records_author(setup):
    setup.setenv('CM_NEMOTRON_LIGHTNING_FALLBACK', '1')
    setup.setattr(config, 'OPENROUTER_SUMMARY_MODEL', llm._ULTRA)
    setup.setattr(config, 'GIGACHAT_AUTH_KEY', '')
    sent = []
    def call(prompt, model):
        sent.append((prompt, model))
        if model == llm._ULTRA:
            return llm._summary_failure('http_404')
        return llm._ModelText(GOOD, model)
    setup.setattr(llm, '_call_openrouter_simple', call)
    meta = dict(META)
    assert llm.summarize_act_motivation(ACT, case_meta=meta) == GOOD
    assert [m for _, m in sent] == [llm._ULTRA, 'nvidia/nemotron-3.5-lightning:free']
    assert sent[0][0] == sent[1][0] and ACT in sent[0][0]
    result = meta['_summary_result']
    assert result['fallback'] and result['model'] == 'openrouter:' + llm._LIGHTNING
    assert [a['status'] for a in result['attempts']] == ['http_404', 'ready']
    assert llm.summarize_act_motivation(ACT, case_meta=meta) == GOOD
    assert meta['_summary_result']['cached'] and len(sent) == 2


def test_denial_in_fallback_response_does_not_imply_granted():
    assert act_publication.summary_agrees('Банк обратился с иском, в удовлетворении отказано.', ACT, '')
    for false_claim in ('Иск удовлетворён.', 'Иск удовлетворен частично.', 'Требования удовлетворены.'):
        assert not act_publication.summary_agrees(false_claim, ACT, '')


@pytest.mark.parametrize('flag,reason', [('0','http_404'), ('1','http_401'), ('1','daily_quota'),
                                        ('1','refused'), ('1','outcome_conflict'), ('1','ready')])
def test_lightning_restricted_to_service_failures(setup, flag, reason):
    setup.setenv('CM_NEMOTRON_LIGHTNING_FALLBACK', flag)
    setup.setattr(config, 'OPENROUTER_SUMMARY_MODEL', llm._ULTRA)
    outcome = {'attempts': []}
    routes = llm._summary_routes(outcome)
    assert next(routes) == ('openrouter', llm._ULTRA)
    outcome['attempts'].append({'status':reason})
    assert list(routes) == [('gigachat', config.GIGACHAT_MODEL)]


def test_vps_enqueues_without_model_attempt_or_retry_delay_then_github_generates(setup, tmp_path):
    setup.setattr(config, 'ACT_SUMMARY_PENDING_PATH', str(tmp_path / 'pending.json'))
    setup.setenv('CM_SUMMARY_GENERATION', '0')
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: pytest.fail('VPS must not call model'))
    setup.setattr(llm, '_fits_context', lambda *a, **kw: (True, {}))
    assert queue.summarize_tracked(ACT, case_meta=META) is None
    job = next(iter(queue._load().values()))
    assert job['status'] == 'pending' and job['runs'] == 0 and 'retry_after' not in job
    assert job['text'] == ACT and job['executor'] == 'github'
    setup.setenv('CM_SUMMARY_GENERATION', '1')
    setup.setenv('GITHUB_ACTIONS', 'true')
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: llm._ModelText(GOOD, 'test-model'))
    assert queue.summarize_tracked(ACT, case_meta=META) == GOOD
    job = next(iter(queue._load().values()))
    assert job['status'] == 'ready' and job['executor'] == 'github' and job['runs'] == 1
    setup.setenv('CM_SUMMARY_GENERATION', '0')
    assert queue.summarize_tracked(ACT, case_meta=META) == GOOD
    assert next(iter(queue._load().values()))['runs'] == 1


def test_vps_imports_old_cache_with_result_date_without_attempt(setup, tmp_path):
    setup.setattr(config, 'ACT_SUMMARY_PENDING_PATH', str(tmp_path / 'pending.json'))
    setup.setattr(llm, '_fits_context', lambda *a, **kw: (True, {}))
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: llm._ModelText(GOOD, 'test-model'))
    assert llm.summarize_act_motivation(ACT, case_meta=dict(META)) == GOOD
    setup.setenv('CM_SUMMARY_GENERATION', '0')
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: pytest.fail('Cache must avoid API'))
    assert queue.summarize_tracked(ACT, case_meta=META) == GOOD
    job = next(iter(queue._load().values()))
    assert job['status'] == 'ready' and job['runs'] == 0
    assert datetime.fromisoformat(job['updated_at']).tzinfo is not None
    assert 'retry_after' not in job


def test_full_source_and_same_prompt_through_all_providers(setup):
    text = ACT.replace('Коллегия проверила', 'Описание истории. '*2500 + '\nУНИКАЛЬНЫЙ МОТИВ В СЕРЕДИНЕ\nКоллегия проверила')
    calls = []
    setup.setattr(llm, '_call_openrouter_simple', lambda p, **kw: calls.append(('or', p)))
    setup.setattr(llm, '_call_gigachat_simple', lambda p: calls.append(('giga', p)) or llm._ModelText(GOOD, 'actual-giga'))
    setup.setattr(llm, '_call_claude_simple', lambda p: pytest.fail('Claude исключён из резервов'))
    # Установленная модель GigaChat-2 вмещает этот полный документ.
    setup.setattr(config, 'GIGACHAT_MODEL', 'GigaChat-2')
    meta = deepcopy(META)
    assert llm.summarize_act_motivation(text, case_meta=meta) == GOOD
    assert [c[0] for c in calls] == ['or']*3 + ['giga']
    assert len({c[1] for c in calls}) == 1
    assert 'УНИКАЛЬНЫЙ МОТИВ В СЕРЕДИНЕ' in calls[0][1]
    assert prepare_act(text, META).text in calls[0][1]
    assert meta['_summary_result']['model'] == 'gigachat:actual-giga'
    cached = json.load(open(config.ACT_SUMMARIES_PATH))
    assert next(iter(cached.values()))['model'] == 'gigachat:actual-giga'


def test_first_success_stops_chain(setup):
    setup.setattr(llm, '_call_openrouter_simple', lambda p, **kw: GOOD)
    setup.setattr(llm, '_call_gigachat_simple', lambda p: pytest.fail('Giga не нужна'))
    setup.setattr(llm, '_call_claude_simple', lambda p: pytest.fail('Claude не нужен'))
    assert llm.summarize_act_motivation(ACT, case_meta=deepcopy(META), use_cache=False) == GOOD
    assert config.METRICS['llm_summary_calls'] == 1


def test_missing_primary_key_still_uses_giga(setup):
    setup.setattr(config, 'OPENROUTER_API_KEY', '')
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **k: pytest.fail('Нет ключа'))
    setup.setattr(llm, '_call_gigachat_simple', lambda p: GOOD)
    assert llm.summarize_act_motivation(ACT, case_meta=deepcopy(META), use_cache=False) == GOOD
    assert config.METRICS['llm_summary_calls'] == 1
    assert config.METRICS['llm_summary_failed'] == 0


@pytest.mark.parametrize('refusal', ['НЕДОСТАТОЧНО_ТЕКСТА', 'Недостаточно текста акта для достоверного пересказа мотивов суда.'])
def test_refusal_has_one_recheck_and_no_provider_shopping(setup, refusal):
    prompts = []
    setup.setattr(llm, '_call_openrouter_simple', lambda p, **kw: prompts.append(p) or refusal)
    setup.setattr(llm, '_call_gigachat_simple', lambda p: pytest.fail('Не ищем согласную модель'))
    setup.setattr(llm, '_call_claude_simple', lambda p: pytest.fail('Не ищем согласную модель'))
    assert queue.summarize_tracked(ACT, case_meta=deepcopy(META)) is None
    assert len(prompts) == 2 and 'Дополнительная проверка' not in prompts[0] and 'Дополнительная проверка' in prompts[1]
    assert ACT in prompts[0] and ACT in prompts[1]
    assert not __import__('os').path.exists(config.ACT_SUMMARIES_PATH)
    job = next(iter(queue._load().values()))
    assert job['status'] == 'refused' and job['refusal_rechecked']
    assert queue.summarize_tracked(ACT, case_meta=deepcopy(META)) is None
    assert len(prompts) == 2


def test_unnecessary_refusal_can_be_recovered(setup):
    answers = iter(['НЕДОСТАТОЧНО_ТЕКСТА', GOOD])
    setup.setattr(llm, '_call_openrouter_simple', lambda p, **kw: next(answers))
    assert queue.summarize_tracked(ACT, case_meta=deepcopy(META)) == GOOD
    assert config.METRICS['llm_summary_calls'] == 2


@pytest.mark.parametrize('fragment', [ACT[:100], ACT[:180], 'Истец просил взыскать долг. '*10, 'Суд первой инстанции удовлетворил требования. '*10])
def test_incomplete_sources_never_spend_calls(setup, fragment):
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **k: pytest.fail('Нет готового акта'))
    assert llm.summarize_act_motivation(fragment, case_meta=deepcopy(META), use_cache=False) is None
    assert config.METRICS['llm_summary_calls'] == 0


def test_context_guard_preserves_source_and_skips_only_small_provider(setup):
    setup.setattr(config, 'SUMMARY_CONTEXT_TOKENS', {'openrouter': 100, 'gigachat': 128000, 'claude': 200000})
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **k: pytest.fail('Документ не вмещается'))
    prompts = []
    setup.setattr(llm, '_call_gigachat_simple', lambda p: prompts.append(p) or GOOD)
    meta = deepcopy(META)
    assert llm.summarize_act_motivation(ACT, case_meta=meta, use_cache=False) == GOOD
    assert ACT in prompts[0]
    assert meta['_summary_result']['attempts'][0]['status'] == 'context_exceeded'


def test_all_contexts_too_small_pending_without_network(setup):
    setup.setattr(config, 'SUMMARY_CONTEXT_TOKENS', dict.fromkeys(('openrouter', 'gigachat', 'claude'), 100))
    assert queue.summarize_tracked(ACT, case_meta=deepcopy(META)) is None
    assert config.METRICS['llm_summary_calls'] == 0
    assert next(iter(queue._load().values()))['status'] == 'context_exceeded'


def test_long_answer_is_not_cut_at_abbreviation_or_partial_reversal(setup):
    answer = 'Оснований для взыскания нет, т.е. задолженность отсутствует. ' * 12 + 'Отменено только взыскание расходов.'
    assert llm._clean_summary(answer) == ''
    assert llm._response_status(answer, ACT, '')[1] == 'answer_too_long'
    short = 'Долг погашен, т.е. обязательство исполнено. Решение отменено только в части расходов.'
    assert llm._clean_summary(short) == short


def test_source_confirmed_vehicle_name_does_not_block_russian_summary(setup):
    text = ACT.replace('Банк просил', 'Исследована стоимость автомобиля Renault\nMaster. Банк просил')
    answer = 'Долг полностью погашен платежами от продажи автомобиля Renault Master. Оснований для взыскания нет.'
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **k: answer)
    setup.setattr(llm, '_call_gigachat_simple', lambda *a, **k: pytest.fail('No fallback for a valid name'))
    meta = deepcopy(META)
    assert llm.summarize_act_motivation(text, case_meta=meta) == answer
    assert [a['status'] for a in meta['_summary_result']['attempts']] == ['ready']
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **k: pytest.fail('Cached summary must be accepted'))
    assert llm.summarize_act_motivation(text, case_meta=meta) == answer
    assert meta['_summary_result']['cached'] is True


@pytest.mark.parametrize('insertion', [
    'Toyota Camry', 'Renault Camaro', 'renault master',
    'Creditный договор', 'lack of доказательств',
])
def test_source_name_exception_keeps_code_switching_and_invented_names_blocked(insertion):
    text = ACT + ' Название автомобиля Renault Master. Credit. lack of.'
    answer = 'Суд проверил доказательства: ' + insertion + '. Оснований для взыскания не установлено.'
    assert llm._response_status(answer, text, '') == ('', 'invalid_answer')


def test_source_name_exception_does_not_bypass_length_language_or_outcome_guards():
    text = ACT + ' Renault Master. Credit.'
    assert not llm.summary_language_ok('Renault Master ' * 10, source=text)
    assert llm._response_status('Доказательства об автомобиле Renault Master исследованы. ' * 15, text, '')[1] == 'answer_too_long'
    assert llm._response_status('Иск банка удовлетворен за счёт автомобиля Renault Master.', text, '')[1] == 'outcome_conflict'


def test_queue_survives_new_run_updates_card_without_new_event(setup):
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **k: None)
    setup.setattr(llm, '_call_gigachat_simple', lambda *a, **k: None)
    setup.setattr(llm, '_call_claude_simple', lambda *a, **k: None)
    assert queue.summarize_tracked(ACT, case_meta=deepcopy(META)) is None
    jobs = queue._load()
    for j in jobs.values():
        j['retry_after'] = (datetime.now(timezone.utc)-timedelta(days=1)).isoformat()
    queue._save(jobs)
    case = {'id': '2-1/2026', 'events': [{'type': 'old'}], 'appeal': {**META, 'act_text': ACT}}
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **k: GOOD)
    queue.retry_pending([case])
    assert queue.attach_ready([case]) == 1
    assert queue.attach_ready([case]) == 0
    assert case['events'] == [{'type': 'old'}]
    assert case['appeal']['act_analysis']['source'] == 'llm_summary'
    assert case['appeal']['act_analysis']['source_hash'] == source_hash(ACT)


def _failed_job_with_cached_answer(monkeypatch):
    monkeypatch.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: GOOD)
    assert llm.summarize_act_motivation(ACT, case_meta=dict(META)) == GOOD
    monkeypatch.setattr(llm, 'summarize_act_motivation', lambda *a, **kw: pytest.fail('Лишний запрос'))
    key = queue._key(ACT, META)
    job = dict(text=ACT, meta=dict(META), source_hash=source_hash(ACT), runs=1,
               status='http_400', retry_after='2099-01-01T00:00:00+00:00',
               updated_at='2026-12-21T03:47:14+00:00')
    queue._save({key: job})
    return key, {'appeal': {**META, 'act_text': ACT}, 'events': [{'type': 'old'}]}


@pytest.mark.parametrize('mode', ['no_keys', 'disabled', 'before_due'])
def test_retry_uses_confirmed_answer_before_keys_deadline_and_batch(setup, mode):
    from court_monitor.digest import summary_audit
    key, case = _failed_job_with_cached_answer(setup)
    if mode == 'no_keys':
        setup.setattr(config, 'OPENROUTER_API_KEY', '')
        setup.setattr(config, 'GIGACHAT_AUTH_KEY', '')
    if mode == 'disabled':
        setup.setenv('CM_SUMMARY_GENERATION', '0')
    setup.setattr(config, 'SUMMARY_RETRY_BATCH', 0)
    cached = next(iter(llm._load_act_summaries().values()))
    calls = config.METRICS['llm_summary_calls']
    summary_audit.reset()
    queue.retry_pending([case])
    saved = queue._load()
    job = saved[key]
    assert job['status'] == 'ready' and job['cached'] and job['summary'] == GOOD
    assert job['updated_at'] == cached['generated_at'] and job['runs'] == 1
    assert 'retry_after' not in job and job['attempts'] == cached['attempts']
    assert job['model'] == cached['model'] and summary_audit.snapshot()[0]['cached']
    assert queue.attach_ready([case]) == 1
    assert case['appeal']['act_analysis']['generated_at'] == cached['generated_at']
    assert case['events'] == [{'type': 'old'}]
    queue.retry_pending([case])
    assert queue._load() == saved and queue.attach_ready([case]) == 0
    assert config.METRICS['llm_summary_calls'] == calls
    assert config.METRICS['llm_summary_cache_hits'] == 1


@pytest.mark.parametrize('change', [
    'different_act', 'ambiguous', 'hash', 'wrong_court', 'wrong_uid', 'no_audit',
    'invalid_time', 'bad_response', 'review', 'broken_cache', 'dynamic_model',
])
def test_offline_retry_requires_matching_valid_answer_and_card(setup, change):
    key, case = _failed_job_with_cached_answer(setup)
    setup.setenv('CM_SUMMARY_GENERATION', '0')
    jobs = queue._load()
    cases = [case]
    cache = llm._load_act_summaries()
    row = next(iter(cache.values()))
    if change == 'different_act':
        case['appeal']['act_text'] += ' Исправление.'
    elif change == 'ambiguous':
        cases.append(deepcopy(case))
    elif change == 'hash':
        jobs[key]['source_hash'] = 'mismatch'
    elif change == 'wrong_court':
        row['preparation']['court_domain'] = 'other.sudrf.ru'
    elif change == 'wrong_uid':
        row['preparation']['judicial_uid'] = 'different'
    elif change == 'no_audit':
        del row['preparation']
    elif change == 'invalid_time':
        row['generated_at'] = 'invalid'
    elif change == 'bad_response':
        row['summary'] = 'НЕДОСТАТОЧНО_ТЕКСТА'
    elif change == 'review':
        jobs[key]['status'] = 'needs_review'
    elif change == 'broken_cache':
        row['attempts'] = 42
    elif change == 'dynamic_model':
        setup.setattr(config, 'OPENROUTER_SUMMARY_MODEL', '__selected__')
        setup.setattr(config, 'OPENROUTER_MODEL', 'топ-1')
        setup.setattr(llm, '_openrouter_resolved_model', None)
        setup.setattr(llm, '_resolve_openrouter_model', lambda: pytest.fail('Запрос рейтинга'))
    queue._save(jobs)
    llm._save_act_summaries(cache)
    queue.retry_pending(cases)
    assert queue._load() == jobs and queue.attach_ready(cases) == 0
    assert llm._load_act_summaries() == cache


@pytest.mark.parametrize('resume', ['render', 'queue'])
def test_interruption_after_cache_write_recovers_without_second_call(setup, resume):
    calls = []
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: calls.append(1) or GOOD)
    original = queue._save
    def interrupted(jobs):
        if next(iter(jobs.values()))['status'] == 'ready':
            raise OSError('Прерывание после сохранения ответа')
        original(jobs)
    setup.setattr(queue, '_save', interrupted)
    with pytest.raises(OSError):
        queue.summarize_tracked(ACT, case_meta=dict(META))
    setup.setattr(queue, '_save', original)
    pending = next(iter(queue._load().values()))
    assert pending['status'] == 'pending' and pending['runs'] == 1
    assert pending['retry_after'] > datetime.now(timezone.utc).isoformat()
    cached = next(iter(llm._load_act_summaries().values()))
    case = {'appeal': {**META, 'act_text': ACT}}
    if resume == 'render':
        assert queue.summarize_tracked(ACT, case_meta=dict(META)) == GOOD
    else:
        queue.retry_pending([case])
    assert queue.attach_ready([case]) == 1
    assert case['appeal']['act_analysis']['generated_at'] == cached['generated_at']
    assert next(iter(queue._load().values()))['runs'] == 1 and calls == [1]


def test_no_attach_to_namesake_or_new_document(setup):
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **k: GOOD)
    queue.summarize_tracked(ACT, case_meta=deepcopy(META))
    namesake = {'appeal': {**META, 'court_domain': 'another.sudrf.ru', 'act_text': ACT}}
    changed = {'appeal': {**META, 'act_text': ACT + 'Дополнение'}}
    assert queue.attach_ready([namesake, changed]) == 0
    assert all('act_analysis' not in c['appeal'] for c in (namesake, changed))


def test_real_retry_and_offline_replay_build_identical_card(setup):
    # Если время до вызова отличается от времени получения ответа, сверка
    # должна сохранять дату ответа, даже при запуске через несколько дней.
    class BeforeCall(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 12, 23, 3, 45, 57, tzinfo=tz)

    setup.setattr(queue, 'datetime', BeforeCall)
    key = queue._key(ACT, META)
    pending = {key: dict(text=ACT, meta=META, source_hash=source_hash(ACT),
                         status='http_400', runs=1, retry_after='2026-12-23T03:40:00+00:00')}
    queue._save(pending)
    calls = []
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: calls.append(1) or GOOD)
    original = {'appeal': {**META, 'act_text': ACT}}
    online = deepcopy(original)
    queue.retry_pending([online])
    assert queue.attach_ready([online]) == 1 and queue._load()[key]['runs'] == 2
    queue._save(pending)
    setup.setenv('CM_SUMMARY_GENERATION', '0')
    queue.retry_pending([original])
    assert queue.attach_ready([original]) == 1 and queue._load()[key]['runs'] == 1
    assert original == online and calls == [1]


def test_refetched_full_source_releases_waiting_job(setup):
    fragment = ACT[:170]
    queue.summarize_tracked(fragment, case_meta=deepcopy(META))
    case = {'appeal': {**META, 'act_text': ACT}}
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **k: GOOD)
    queue.retry_pending([case])
    assert queue.attach_ready([case]) == 1
    assert {j['status'] for j in queue._load().values()} == {'ready', 'superseded'}


def test_daily_quota_survives_process_and_does_not_block_giga(setup):
    llm._remember_daily_quota()
    setup.setattr(llm, '_openrouter_daily_exhausted', set())
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **k: pytest.fail('Квота исчерпана'))
    setup.setattr(llm, '_call_gigachat_simple', lambda p: GOOD)
    assert llm.summarize_act_motivation(ACT, case_meta=deepcopy(META), use_cache=False) == GOOD
    assert config.METRICS['llm_summary_calls'] == 1


@pytest.mark.parametrize('configured', [False, True])
def test_old_incomplete_jobs_are_normalized_without_model_attempt_or_audit(setup, configured):
    from court_monitor.digest import summary_audit
    setup.setattr(llm, 'summaries_configured', lambda: configured)
    setup.setattr(llm, 'summarize_act_motivation', lambda *a, **k: pytest.fail('Неполный источник'))
    jobs = {}
    for i, status in enumerate(('pending', 'technical_error', 'timeout')):
        text = ACT[:170] + str(i)
        jobs[queue._key(text, META)] = {
            'text': text, 'meta': deepcopy(META), 'source_hash': source_hash(text),
            'status': status, 'runs': i, 'updated_at': '2026-09-01',
            'retry_after': '2099-01-01',
            'attempts': [{'provider': 'openrouter', 'model': 'actual-model', 'status': 'timeout'}],
        }
    before = deepcopy(jobs)
    queue._save(jobs)
    summary_audit.reset()
    queue.retry_pending([])
    normalized = queue._load()
    assert set(normalized) == set(before)
    for key, job in normalized.items():
        assert job['status'] == 'source_incomplete'
        assert job['preparation']['status'] == 'source_incomplete'
        assert 'retry_after' not in job
        for field in ('text', 'meta', 'source_hash', 'runs', 'updated_at', 'attempts'):
            assert job[field] == before[key][field]
    assert summary_audit.snapshot() == []
    setup.setattr(queue, '_save', lambda *a: pytest.fail('Повторная классификация ничего не меняет'))
    queue.retry_pending([])


def test_normalized_sources_do_not_take_retry_batch_from_full_act(setup):
    setup.setattr(config, 'SUMMARY_RETRY_BATCH', 1)
    jobs = {}
    for i in range(3):
        text = ACT[:170] + str(i)
        jobs[queue._key(text, META)] = {
            'text': text, 'meta': deepcopy(META), 'source_hash': source_hash(text),
            'status': 'pending', 'runs': 0,
        }
    key = queue._key(ACT, META)
    jobs[key] = {'text': ACT, 'meta': deepcopy(META), 'source_hash': source_hash(ACT),
                 'status': 'technical_error', 'runs': 1}
    queue._save(jobs)
    calls = []
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: calls.append(1) or GOOD)
    queue.retry_pending([])
    after = queue._load()
    assert calls == [1] and after[key]['status'] == 'ready' and after[key]['runs'] == 2
    assert all(j['runs'] == 0 for k, j in after.items() if k != key)


def test_current_incomplete_source_is_saved_without_incrementing_runs(setup):
    from court_monitor.digest import summary_audit
    setup.setattr(llm, 'summarize_act_motivation', lambda *a, **k: pytest.fail('Неполный источник'))
    summary_audit.reset()
    assert queue.summarize_tracked(ACT[:170], case_meta=deepcopy(META)) is None
    job = next(iter(queue._load().values()))
    assert job['status'] == 'source_incomplete' and job['runs'] == 0
    assert not job.get('attempts') and 'retry_after' not in job
    assert [row['status'] for row in summary_audit.snapshot()] == ['source_incomplete']


def test_markup_keeps_paragraphs_numbers_redactions_and_tables():
    html = '<body><nav>Меню</nav><div id="cont_doc1"><p>Суд не согласился.</p><p>&lt;данные изъяты&gt; — 1 234,50 руб.</p><table><tr><td>Долг</td><td>0</td></tr></table><script>noise()</script></div><footer>Чужой акт</footer></body>'
    text = act_page_text(html)
    assert 'Суд не согласился.\n' in text and '<данные изъяты> — 1 234,50 руб.' in text
    assert 'Долг | 0' in text
    assert all(x not in text for x in ('Меню', 'Чужой акт', 'noise'))


@pytest.mark.parametrize('meta,status', [({**META, 'case_number': '33-999/2026'}, 'case_mismatch'), ({**META, 'source_url': 'https://wrong.sudrf.ru/act'}, 'court_mismatch'), ({**META, 'stage': 'first_instance'}, 'stage_mismatch')])
def test_wrong_identity_does_not_reach_model(meta, status):
    assert prepare_act(ACT, meta).status == status


def test_legacy_8000_chars_can_be_confirmed_without_hash_change(setup):
    text = ACT.replace('Коллегия', 'А'*(8000-len(ACT)) + 'Коллегия', 1)
    assert len(text) == 8000
    assert queue.summarize_tracked(text, case_meta=deepcopy(META)) is None
    case = {'appeal': {**META, 'act_text': text}}
    queue.attach_ready([case])
    assert case['appeal']['act_summary_needs_source']
    act_publication.observe(case['appeal'], text, datetime.now().date(), present=True,
                            source_url='https://example.sudrf.ru/act')
    assert not case['appeal']['act_summary_needs_source']
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: GOOD)
    queue.retry_pending([case])
    assert queue.attach_ready([case]) == 1
    assert {j['status'] for j in queue._load().values()} == {'ready'}


def test_cassation_internal_number_and_document_number_are_aliases():
    text = ACT.replace('АПЕЛЛЯЦИОННОЕ', 'КАССАЦИОННОЕ').replace('33-700/2026', '88-700/2026')
    meta = dict(META, stage='cassation', case_number='8Г-799/2026', cassation_number='88-700/2026')
    assert prepare_act(text, meta).status == 'ready'
    assert prepare_act(text, dict(meta, cassation_number='88-999/2026')).status == 'case_mismatch'
    text = '86RS0001-01-2026-000001-01\n' + text
    assert prepare_act(text, dict(meta, judicial_uid='86RS0001-01-2026-000002-01')).status == 'uid_mismatch'


def test_cached_procedural_action_of_wrong_court_is_rejected(setup):
    text = ACT.replace('Определила: решение отменить, в удовлетворении иска банка отказать.',
                       'Определила: определение районного суда оставить без изменения, жалобу без удовлетворения.')
    wrong = 'Кассационная инстанция оставила заявление без рассмотрения из-за наличия спора о праве.'
    right = 'Кассационная инстанция согласилась с оставлением заявления без рассмотрения из-за наличия спора о праве.'
    assert llm._response_status(wrong, text, '')[1] == 'outcome_conflict'
    assert llm._response_status(right, text, '')[1] == 'ready'
    job = {'text': text, 'meta': META, 'status': 'ready', 'summary': wrong,
           'source_hash': source_hash(text), 'updated_at': '2026-10-06', 'runs': 1}
    queue._save({queue._key(text, META): job})
    case = {'appeal': {**META, 'act_text': text}}
    assert queue.attach_ready([case]) == 0
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: right)
    queue.retry_pending([case])
    assert queue.attach_ready([case]) == 1
    assert right in case['appeal']['act_analysis']['html']


def test_run_queue_preserves_bank_events_and_history_in_cold_archive(setup, tmp_path):
    from court_monitor.storage import save_bank_json, load_bank_json, save_json, load_json
    paths = {'JSON_PATH': 'cases.json', 'JSON_ARCHIVE_PATH': 'cases_archive.json',
             'JSON_BANK_PATH': 'cases_bank.json', 'JSON_BANK_EVENTS_PATH': 'cases_bank_events.json',
             'JSON_BANK_ARCHIVE_PATH': 'cases_bank_archive.json',
             'JSON_BANK_ARCHIVE_EVENTS_PATH': 'cases_bank_archive_events.json'}
    for field, filename in paths.items():
        setup.setattr(config, field, str(tmp_path/filename))
    events = [{'date':'2026-01-01', 'text':'Событие до пересказа'}]
    bank = {'version': 1, 'track': 'plaintiff_light', 'cases': [
        {'id':'2-1/2026', 'first_instance':{'events':events, 'court_domain':'example.sudrf.ru'},
         'appeal': {**META, 'act_text': ACT}}]}
    save_bank_json(bank, config.JSON_BANK_PATH, config.JSON_BANK_EVENTS_PATH)
    other_text = ACT.replace('33-700/2026', '33-701/2026')
    other_meta = dict(META, case_number='33-701/2026')
    cold = {'version':1, 'cases':[{'id':'2-2/2026', 'current_stage':'first_instance',
              'history':[{'appeal':{**other_meta, 'act_text':other_text},
                          'first_instance':{'events':events}}]}]}
    cold_path = config.bank_cold_archive_path(2025)
    save_json(cold, cold_path)
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: GOOD)
    queue.summarize_tracked(ACT, case_meta=deepcopy(META))
    queue.summarize_tracked(other_text, case_meta=other_meta)
    setup.setattr(runs, 'send_telegram', lambda *a, **kw: pytest.fail('Новая рассылка'))
    setup.setattr(runs, 'send_web_push', lambda *a, **kw: pytest.fail('Новый push'))
    runs._process_act_summary_queue(retry=True)
    result = load_bank_json(config.JSON_BANK_PATH, config.JSON_BANK_EVENTS_PATH)
    assert result['track'] == 'plaintiff_light'
    assert result['cases'][0]['first_instance']['events'] == events
    assert result['cases'][0]['appeal']['act_analysis']['source'] == 'llm_summary'
    archived = load_json(cold_path)['cases'][0]
    assert archived['current_stage'] == 'first_instance'
    assert archived['history'][0]['first_instance']['events'] == events
    assert archived['history'][0]['appeal']['act_analysis']['source'] == 'llm_summary'


@pytest.mark.parametrize('payload,http_status', [(None,200), ({'access_token':None},200),
    ({'code':6,'message':'credentials does not match'},401)])
def test_giga_oauth_failure_stops_without_claude(setup, payload, http_status):
    import requests
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: None)
    calls=[]
    def post(url, **kw):
        calls.append(url)
        response=requests.Response()
        response.status_code=http_status if url==config.GIGACHAT_OAUTH_URL else 200
        data=payload if url==config.GIGACHAT_OAUTH_URL else {
            'content':[{'type':'text','text':GOOD}], 'model':'actual-haiku', 'stop_reason':'end_turn'}
        response._content=json.dumps(data).encode()
        return response
    setup.setattr(llm.requests,'post',post)
    meta=deepcopy(META)
    assert llm.summarize_act_motivation(ACT,case_meta=meta,use_cache=False) is None
    assert calls==[config.GIGACHAT_OAUTH_URL]
    assert meta['_summary_result']['status'] != 'ready'
    assert {a['provider'] for a in meta['_summary_result']['attempts']} == {'openrouter', 'gigachat'}


@pytest.mark.parametrize('action',['отказал в восстановлении срока','отклонил требования истца',
                                   'прекратил производство по делу'])
def test_upholding_is_not_first_instance_procedural_action(action):
    source=ACT.rsplit('Определила:',1)[0]+'Определила: определение районного суда оставить без изменения, жалобу без удовлетворения.'
    assert not act_publication.summary_agrees('Кассационный суд '+action+'.',source,'')
    assert act_publication.summary_agrees('Суд первой инстанции '+action+'. Кассация согласилась с его выводами.',source,'')


def test_result_check_uses_last_spaced_heading_not_quoted_old_judgment():
    text = ('Районный суд решил: исковые требования удовлетворить. '
            'Апелляция проверила новые документы. Платежи полностью погасили долг. '
            'О П Р Е Д Е Л И Л А: решение отменить, в удовлетворении иска отказать.')
    assert act_publication.summary_source(text)
    assert not act_publication.summary_agrees('Исковые требования удовлетворены.', text, '')
    assert act_publication.summary_agrees(GOOD, text, '')


@pytest.mark.parametrize('answer', [
    'Как и любая языковая модель, GigaChat не обладает собственным мнением. Разговоры на некоторые темы временно ограничены.',
    'К сожалению, иногда генеративные языковые модели могут создавать некорректные ответы, основанные на открытых источниках. Во избежание неправильного толкования, ответы на вопросы, связанные с чувствительными темами, временно ограничены. Благодарим за понимание.',
    'Генеративные языковые модели не обладают собственным мнением — их ответы являются обобщением информации, находящейся в открытом доступе. Чтобы избежать ошибок и неправильного толкования, разговоры на чувствительные темы могут быть ограничены.',
])
def test_provider_topic_refusal_stays_pending_without_claude(setup, answer):
    setup.setattr(config, 'LLM_PROVIDER', 'gigachat')
    calls=[]
    setup.setattr(llm, '_call_gigachat_simple', lambda *a, **kw: calls.append(1) or answer)
    setup.setattr(llm, '_call_claude_simple', lambda *a, **kw: pytest.fail('Claude исключён из резервов'))
    assert queue.summarize_tracked(ACT,case_meta=deepcopy(META)) is None
    assert queue.summarize_tracked(ACT,case_meta=deepcopy(META)) is None
    assert calls==[1]
    job=next(iter(queue._load().values()))
    assert job['status']=='provider_refusal' and job['attempts'][0]['status']=='provider_refusal'
    assert not job['refusal_rechecked']
    assert not llm._load_act_summaries()


def test_ultra_topic_refusal_is_not_cached_without_reserve(setup):
    setup.setattr(config, 'LLM_PROVIDER', 'gigachat')
    setup.setattr(config, 'GIGACHAT_MODEL', 'GigaChat-3-Ultra')
    setup.setattr(config, 'LLM_SUMMARY_PROVIDER_FALLBACK', False)
    answer = ('К сожалению, иногда генеративные языковые модели могут создавать некорректные ответы, '
              'основанные на открытых источниках. Во избежание неправильного толкования, ответы на вопросы, '
              'связанные с чувствительными темами, временно ограничены. Благодарим за понимание.')
    calls = []
    setup.setattr(llm, '_call_gigachat_simple', lambda *a, **kw: calls.append(1) or answer)
    setup.setattr(llm, '_call_claude_simple', lambda *a, **kw: pytest.fail('Резерв выключен'))
    assert queue.summarize_tracked(ACT, case_meta=deepcopy(META)) is None
    assert calls == [1]
    job = next(iter(queue._load().values()))
    assert job['status'] == 'provider_refusal'
    assert not job['refusal_rechecked']
    assert not llm._load_act_summaries()


@pytest.mark.parametrize('answer', ['', 'Поставщик ограничил обработку этого запроса.'])
@pytest.mark.parametrize('fallback', [False, True])
def test_giga_blacklist_response_never_becomes_summary(setup, answer, fallback):
    import requests
    setup.setattr(config, 'LLM_PROVIDER', 'gigachat')
    setup.setattr(config, 'GIGACHAT_MODEL', 'GigaChat-2-Pro')
    setup.setattr(config, 'LLM_SUMMARY_PROVIDER_FALLBACK', fallback)
    setup.setattr(llm, '_gigachat_access_token', lambda: 'test-token')
    calls = []
    def post(*args, **kw):
        calls.append(1)
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps({'model': 'GigaChat-2-Pro:test', 'choices': [
            {'message': {'content': answer}, 'finish_reason': 'blacklist'}
        ]}).encode()
        return response
    setup.setattr(llm.requests, 'post', post)
    def claude(*args, **kw):
        pytest.fail('Claude исключён из резервов')
    setup.setattr(llm, '_call_claude_simple', claude)
    assert queue.summarize_tracked(ACT, case_meta=deepcopy(META)) is None
    assert calls == [1]
    job = next(iter(queue._load().values()))
    assert job['status'] == 'provider_refusal'
    assert job['attempts'][0]['status'] == 'provider_refusal'
    assert job['attempts'][0]['model'] == 'GigaChat-2-Pro:test'
    assert not job['refusal_rechecked']
    cache = llm._load_act_summaries()
    assert all(row['summary'] == GOOD for row in cache.values())
    assert not cache


def test_giga_oauth_cache_expires_and_is_isolated_by_credentials(setup):
    import requests
    calls=[]; now=[1000.0]
    setup.setattr(llm.time, 'time', lambda: now[0])
    def post(*args, **kw):
        calls.append(1)
        r=requests.Response();r.status_code=200
        r._content=json.dumps({'access_token':f'token-{len(calls)}','expires_at':(now[0]+1800)*1000}).encode()
        return r
    setup.setattr(llm.requests,'post',post)
    assert llm._gigachat_access_token()=='token-1'
    assert llm._gigachat_access_token()=='token-1'
    now[0]+=1741
    assert llm._gigachat_access_token()=='token-2'
    setup.setattr(config,'GIGACHAT_AUTH_KEY','another-key')
    assert llm._gigachat_access_token()=='token-3'


@pytest.mark.parametrize('same_hash', [False, True])
def test_old_source_job_does_not_mark_confirmed_full_source_incomplete(setup, same_hash):
    old = ACT.replace('Коллегия', 'А' * (8000-len(ACT)) + 'Коллегия', 1) if same_hash else ACT[:170]
    full = old if same_hash else ACT
    queue.summarize_tracked(old, case_meta=deepcopy(META))
    case = {'appeal': {**META, 'act_text': old}}
    queue.attach_ready([case])
    assert case['appeal']['act_summary_needs_source'] is True
    act_publication.observe(case['appeal'], full, datetime.now().date(), present=True,
                            source_url='https://example.sudrf.ru/act')
    assert case['appeal']['act_summary_needs_source'] is False
    setup.setattr(llm, 'summaries_configured', lambda: False)
    queue.retry_pending([case])
    assert queue.attach_ready([case]) == 0
    assert case['appeal']['act_summary_needs_source'] is False
    assert case['appeal']['act_text'] == full


def test_source_replacement_is_durable_before_model_and_recovers_after_interruption(setup):
    fragment = ACT[:170]
    queue.summarize_tracked(fragment, case_meta=deepcopy(META))
    old_key, new_key = queue._key(fragment, META), queue._key(ACT, META)
    case = {'events': [{'type': 'old'}], 'appeal': {**META, 'act_text': ACT}}
    original = queue.summarize_tracked
    def interrupted(text, *, case_meta):
        saved = queue._load()
        assert saved[old_key]['status'] == 'superseded'
        assert saved[new_key]['status'] == 'pending'
        assert saved[new_key]['text'] == ACT and saved[new_key]['runs'] == 0
        raise SystemExit('Процесс завершился до обращения к модели')
    setup.setattr(queue, 'summarize_tracked', interrupted)
    with pytest.raises(SystemExit):
        queue.retry_pending([case])
    setup.setattr(queue, 'summarize_tracked', original)
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: GOOD)
    queue.retry_pending([case])
    assert queue._load()[new_key]['status'] == 'ready'
    queue.attach_ready([case])
    assert case['appeal']['act_analysis']['source'] == 'llm_summary'
    assert case['events'] == [{'type': 'old'}]


def test_failed_atomic_source_replacement_keeps_original_retryable(setup):
    fragment = ACT[:170]
    queue.summarize_tracked(fragment, case_meta=deepcopy(META))
    old_key, new_key = queue._key(fragment, META), queue._key(ACT, META)
    before = queue._load()
    original = queue._save
    def disk_full(jobs):
        assert jobs[old_key]['status'] == 'superseded' and new_key in jobs
        raise OSError('Недостаточно места')
    setup.setattr(queue, '_save', disk_full)
    case = {'appeal': {**META, 'act_text': ACT}}
    with pytest.raises(OSError):
        queue.retry_pending([case])
    assert queue._load() == before
    setup.setattr(queue, '_save', original)
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: GOOD)
    queue.retry_pending([case])
    assert queue._load()[new_key]['status'] == 'ready'


def test_source_replacement_preserves_existing_ready_result_and_model_audit(setup):
    fragment = ACT[:170]
    queue.summarize_tracked(fragment, case_meta=deepcopy(META))
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: GOOD)
    queue.summarize_tracked(ACT, case_meta=deepcopy(META))
    key = queue._key(ACT, META)
    ready = queue._load()[key]
    cache = deepcopy(llm._load_act_summaries())
    setup.setattr(llm, 'summarize_act_motivation', lambda *a, **kw: pytest.fail('Пересказ уже готов'))
    case = {'appeal': {**META, 'act_text': ACT}}
    queue.retry_pending([case])
    assert queue._load()[key] == ready
    assert llm._load_act_summaries() == cache
    assert queue.attach_ready([case]) == 1
    assert case['appeal']['act_analysis']['model'] == ready['model']


def test_source_refresh_needs_unique_case_link(setup):
    fragment = ACT[:170]
    queue.summarize_tracked(fragment, case_meta=deepcopy(META))
    setup.setattr(llm, 'summarize_act_motivation', lambda *a, **kw: pytest.fail('Неоднозначная связка'))
    cases = [{'appeal': {**META, 'act_text': ACT}} for _ in range(2)]
    queue.retry_pending(cases)
    assert {j['status'] for j in queue._load().values()} == {'source_incomplete'}
    assert queue.attach_ready(cases) == 0


def test_same_hash_confirmation_releases_direct_summary_call(setup):
    text = ACT.replace('Коллегия', 'А' * (8000-len(ACT)) + 'Коллегия', 1)
    assert queue.summarize_tracked(text, case_meta=deepcopy(META)) is None
    received = dict(META, act_received_at='2026-10-10T07:00:00+00:00')
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: GOOD)
    assert queue.summarize_tracked(text, case_meta=received) == GOOD
    jobs = queue._load()
    assert len(jobs) == 1
    job = next(iter(jobs.values()))
    assert job['status'] == 'ready' and job['runs'] == 1
    assert job['meta']['act_received_at'] == received['act_received_at']


def test_malformed_and_unknown_jobs_do_not_block_real_retry(setup):
    from court_monitor.digest import summary_audit
    base = {'text': ACT, 'meta': deepcopy(META), 'source_hash': source_hash(ACT),
            'status': 'pending', 'runs': 0}
    jobs = {'not-object': [], 'unknown': dict(base, status='new_unknown_status'),
            'bad-status-list': dict(base, status=[]), 'bad-status-object': dict(base, status={}),
            'bad-counter': dict(base, runs='one'),
            'bad-meta': dict(base, meta=dict(META, case_number=42)),
            'bad-ready': dict(base, status='ready', summary=['invalid'])}
    key = queue._key(ACT, META)
    jobs[key] = deepcopy(base)
    queue._save(jobs)
    calls = []
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: calls.append(1) or GOOD)
    queue.retry_pending([])
    after = queue._load()
    assert calls == [1] and after[key]['status'] == 'ready'
    assert all(after[k] == job for k, job in jobs.items() if k != key)
    assert all(summary_audit.classify_job(after[k]) == 'needs_review' for k in jobs if k != key)
    case = {'appeal': {**META, 'act_text': ACT}}
    assert queue.attach_ready([case]) == 1


@pytest.mark.parametrize('corrupt', [[], {}, None])
def test_direct_call_preserves_corrupt_saved_record_without_model(setup, corrupt):
    key = queue._key(ACT, META)
    queue._save({key: corrupt})
    setup.setattr(llm, 'summarize_act_motivation', lambda *a, **kw: pytest.fail('Повреждённая запись'))
    assert queue.summarize_tracked(ACT, case_meta=deepcopy(META)) is None
    assert queue._load() == {key: corrupt}


@pytest.mark.parametrize('corrupt', [[], None])
def test_replacement_does_not_close_source_into_corrupt_target(setup, corrupt):
    fragment = ACT[:170]
    queue.summarize_tracked(fragment, case_meta=deepcopy(META))
    old_key, new_key = queue._key(fragment, META), queue._key(ACT, META)
    jobs = queue._load()
    jobs[new_key] = corrupt
    queue._save(jobs)
    setup.setattr(llm, 'summarize_act_motivation', lambda *a, **k: pytest.fail('Corrupt replacement'))
    queue.retry_pending([{'appeal': {**META, 'act_text': ACT}}])
    after = queue._load()
    assert after[old_key]['status'] == 'source_incomplete'
    assert after[new_key] == corrupt


@pytest.mark.parametrize('reason', ['http_400','http_401','http_402','http_403','http_404','http_422'])
def test_permanent_provider_failure_is_not_repeated(setup, reason):
    calls=[]
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **k: calls.append('or') or llm._summary_failure(reason))
    setup.setattr(llm, '_call_gigachat_simple', lambda p: calls.append('giga') or GOOD)
    meta=deepcopy(META)
    assert llm.summarize_act_motivation(ACT, case_meta=meta, use_cache=False)==GOOD
    assert calls==['or','giga']
    assert meta['_summary_result']['attempts'][0]['status']==reason


def _model_change_jobs():
    old = {'text': ACT, 'meta': deepcopy(META), 'source_hash': source_hash(ACT),
           'status': 'http_404', 'runs': 1, 'retry_after': '2020-01-01',
           'attempts': [{'provider': 'openrouter', 'model': 'old', 'status': 'http_404'}]}
    ready = {**deepcopy(old), 'status': 'ready', 'summary': GOOD, 'model': 'new',
             'updated_at': '2026-10-15T03:47:48+00:00',
             'attempts': [{'provider': 'openrouter', 'model': 'new', 'status': 'ready'}]}
    return {'old-key': old, 'new-key': ready}


def test_reconcile_model_change_is_offline_idempotent_and_preserves_audit(setup):
    from court_monitor.digest import summary_audit
    jobs = _model_change_jobs()
    before = deepcopy(jobs)
    setup.setattr(llm, 'summarize_act_motivation', lambda *a, **k: pytest.fail('No model'))
    setup.setattr(llm.requests, 'post', lambda *a, **k: pytest.fail('No network'))
    queue._save(jobs)
    assert queue.reconcile_pending() == {'old-key': 'new-key'}
    saved = queue._load()
    assert saved['new-key'] == before['new-key']
    assert saved['old-key']['attempts'] == before['old-key']['attempts']
    assert saved['old-key']['runs'] == before['old-key']['runs']
    assert saved['old-key']['superseded_status'] == 'http_404'
    assert saved['old-key']['superseded_by'] == 'new-key'
    assert saved['old-key']['text'] == ACT
    assert summary_audit.backlog_snapshot(saved) == {'ready': 1, 'superseded': 1,
        'waiting_source': 0, 'needs_review': 0, 'retry_pending': 0}
    from pathlib import Path
    path = Path(config.ACT_SUMMARY_PENDING_PATH)
    content = path.read_bytes()
    assert queue.reconcile_pending() == {}
    assert path.read_bytes() == content


@pytest.mark.parametrize('field,value', [
    ('court_domain', 'other.sudrf.ru'), ('stage', 'cassation'),
    ('case_number', '33-701/2026'), ('judicial_uid', 'another-uid'),
    ('document_uid', 'another-doc'), ('source_url', 'https://example.sudrf.ru/new'),
    ('act_received_at', '2026-10-16'), ('verdict_label', 'Иск удовлетворён'),
])
def test_reconcile_keeps_distinct_or_conflicting_identity(setup, field, value):
    jobs = _model_change_jobs()
    jobs['old-key']['meta'][field] = value
    before = deepcopy(jobs)
    assert queue.reconcile_completed(jobs) == {}
    assert jobs == before


@pytest.mark.parametrize('mutation', ['different_text', 'bad_hash', 'bad_ready_hash',
    'invalid_summary', 'incomplete_source', 'malformed', 'needs_review', 'failed_replacement'])
def test_reconcile_requires_proven_success_and_unchanged_source(setup, mutation):
    jobs = _model_change_jobs()
    if mutation == 'different_text':
        jobs['old-key']['text'] += ' Дополнительный абзац.'
        jobs['old-key']['source_hash'] = source_hash(jobs['old-key']['text'])
    elif mutation == 'bad_hash': jobs['old-key']['source_hash'] = 'wrong'
    elif mutation == 'bad_ready_hash': jobs['new-key']['source_hash'] = 'wrong'
    elif mutation == 'invalid_summary': jobs['new-key']['summary'] = 'НЕДОСТАТОЧНО_ТЕКСТА'
    elif mutation == 'incomplete_source':
        for job in jobs.values(): job.update(text=ACT[:100], source_hash=source_hash(ACT[:100]))
    elif mutation == 'malformed': jobs['new-key']['meta'] = []
    elif mutation == 'needs_review': jobs['old-key']['status'] = 'needs_review'
    elif mutation == 'failed_replacement': jobs['new-key']['status'] = 'http_503'
    before = deepcopy(jobs)
    assert queue.reconcile_completed(jobs) == {}
    assert jobs == before


def test_retry_closes_old_model_success_before_keys_due_and_batch(setup):
    jobs = _model_change_jobs()
    jobs['old-key']['retry_after'] = '2099-01-01'
    queue._save(jobs)
    setup.setattr(llm, 'summaries_configured', lambda: False)
    setup.setattr(llm, 'summarize_act_motivation', lambda *a, **k: pytest.fail('No model'))
    setup.setattr(config, 'SUMMARY_RETRY_BATCH', 0)
    queue.retry_pending([])
    assert queue._load()['old-key']['status'] == 'superseded'


def test_retry_success_after_model_change_closes_old_key_immediately(setup):
    old = _model_change_jobs()['old-key']
    queue._save({'old-key': old})
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **k: GOOD)
    queue.retry_pending([])
    saved = queue._load()
    target = queue._key(ACT, META)
    assert saved['old-key']['superseded_by'] == target
    assert saved[target]['status'] == 'ready'
    assert config.METRICS['llm_summary_calls'] == 1
    queue.retry_pending([])
    assert config.METRICS['llm_summary_calls'] == 1


def test_cached_success_also_closes_legacy_retry(setup):
    jobs = _model_change_jobs()
    jobs[queue._key(ACT, META)] = jobs.pop('new-key')
    queue._save(jobs)
    setup.setattr(llm, 'summarize_act_motivation', lambda *a, **k: pytest.fail('No model'))
    assert queue.summarize_tracked(ACT, case_meta=deepcopy(META)) == GOOD
    assert queue._load()['old-key']['status'] == 'superseded'


@pytest.mark.parametrize('primary', ['openrouter', 'gigachat'])
def test_claude_key_alone_does_not_configure_summary_reserve(setup, primary):
    setup.setattr(config, 'LLM_PROVIDER', primary)
    setup.setattr(config, 'OPENROUTER_API_KEY', '')
    setup.setattr(config, 'GIGACHAT_AUTH_KEY', '')
    setup.setattr(llm, '_call_claude_simple', lambda *a, **kw: pytest.fail('Claude исключён из резервов'))
    assert not llm.summaries_configured()
    meta = deepcopy(META)
    assert llm.summarize_act_motivation(ACT, case_meta=meta, use_cache=False) is None
    assert meta['_summary_result']['status'] == 'missing_keys'


def test_both_providers_fail_keeps_queue_without_claude(setup):
    calls = []
    setup.setattr(llm, '_call_openrouter_simple', lambda *a, **kw: calls.append('openrouter'))
    setup.setattr(llm, '_call_gigachat_simple', lambda *a, **kw: calls.append('gigachat'))
    setup.setattr(llm, '_call_claude_simple', lambda *a, **kw: pytest.fail('Claude исключён из резервов'))
    assert queue.summarize_tracked(ACT, case_meta=deepcopy(META)) is None
    assert calls == ['openrouter'] * 3 + ['gigachat']
    job = next(iter(queue._load().values()))
    assert job['status'] == 'technical_error'
    assert not llm._load_act_summaries()
