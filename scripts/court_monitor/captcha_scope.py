"""Явный выбор разделов из реестра территории и совместимые ключи журналов."""
from dataclasses import dataclass
from functools import lru_cache
import logging
import os

from court_monitor.regions import get_region, CourtConfig
from court_monitor.regions.tyumen import FI_CAPTCHA_DEFAULT_DOMAINS


@dataclass(frozen=True)
class Scope:
    region: str
    section: str
    court: CourtConfig

    @property
    def domain(self):
        return self.court.domain

    @property
    def delo_id(self):
        return self.court.delo_id

    @property
    def srv_num(self):
        return self.court.srv_num

    @property
    def table(self):
        return self.court._delo_table

    @property
    def name_field(self):
        return self.court._name_field

    @property
    def new(self):
        return self.court._new_param

    @property
    def origin(self):
        return 'https://' + self.domain.replace('--', '.')

    @property
    def hosts(self):
        return {self.domain, self.domain.replace('--', '.')}

    @property
    def form_url(self):
        return (self.origin + f'/modules.php?name=sud_delo&srv_num={self.srv_num}'
                f'&name_op=sf&delo_id={self.delo_id}&new={self.new}')

    @property
    def group(self):
        return f'{self.region}:{self.section}:{self.domain}'

    @property
    def key(self):
        return f'{self.group}:{self.srv_num}'

    @property
    def bucket(self):
        # Продолжаем вести оба прежних формата для установленных читателей.
        if self.group == 'hmao:appeal:oblsud--hmao.sudrf.ru' and self.srv_num == 1:
            return 'appeal_captcha'
        if self.region == 'tyumen' and self.section == 'first_instance' and self.srv_num == 1:
            return 'fi_captcha'
        return 'court_captcha'

    @property
    def storage_key(self):
        return self.domain if self.bucket == 'fi_captcha' else self.key

    def read(self, record, suffix=''):
        value = record.get(self.bucket + suffix) or {}
        if self.bucket == 'appeal_captcha':
            return value
        return value.get(self.storage_key) or {}

    def put(self, record, value, suffix=''):
        if self.bucket == 'appeal_captcha':
            record[self.bucket + suffix] = value
        else:
            record.setdefault(self.bucket + suffix, {})[self.storage_key] = value


@lru_cache(maxsize=8)
def registry(region):
    cfg = get_region(region)
    groups = (('first_instance', cfg.first_instance_courts), ('appeal', cfg.appeal_courts),
              ('cassation', (cfg.cassation_court,)), ('presidium', cfg.presidium_courts))
    return tuple(Scope(region, section, c) for section, courts in groups
                 for c in courts if c.enabled and c.source == 'sudrf')


def scope_for(region, court):
    return next((s for s in registry(region) if s.court == court), None)


def recorded(value):
    """Идентификаторы из старых журналов допустимы только для прежних разделов."""
    if not isinstance(value, dict) or value.get('region') not in (
            'hmao', 'tyumen', 'bashkortostan', 'sverdlovsk_yanao'):
        return None
    for s in registry(value['region']):
        if (s.domain == value.get('court') and s.delo_id == value.get('delo_id')
                and s.srv_num == value.get('srv_num', 1)
                and value.get('section', s.section if s.bucket != 'court_captcha' else None) == s.section):
            return s
    return None


def parse_selection(region, raw):
    """Включение группы выбирает все её площадки. Исключения только точечные."""
    if not raw:
        return frozenset()
    scopes = registry(region)
    groups = {s.group for s in scopes}
    selected, excluded = set(), set()
    for item in raw.split(','):
        if item.startswith('-'):
            key = item[1:]
            if key in excluded or key not in {s.key for s in scopes}:
                raise ValueError('Неизвестная или повторная площадка')
            excluded.add(key)
        elif item in groups and item not in selected:
            selected.add(item)
        else:
            raise ValueError('Неизвестный или повторный раздел суда')
    keys = {s.key for s in scopes if s.group in selected}
    if not excluded <= keys:
        raise ValueError('Исключена площадка неподключённого суда')
    return frozenset(keys - excluded)


@lru_cache(maxsize=16)
def _checked_selection(region, raw):
    try:
        return parse_selection(region, raw)
    except ValueError as exc:
        logging.getLogger(__name__).warning('CAPTCHA_COURTS: %s. Распознавание отключено.', exc)
        return frozenset()


def selected(region):
    raw = os.environ.get('CAPTCHA_COURTS')
    # Переход со старых установок. Даже пустой новый список приоритетнее старых флагов.
    if raw is None:
        if region == 'hmao' and os.environ.get('HMAO_APPEAL_CAPTCHA_ENABLED') == '1':
            raw = 'hmao:appeal:oblsud--hmao.sudrf.ru'
        elif region == 'tyumen' and os.environ.get('TYUMEN_FI_CAPTCHA_ENABLED') == '1':
            old = os.environ.get('TYUMEN_FI_CAPTCHA_COURTS', ','.join(sorted(FI_CAPTCHA_DEFAULT_DOMAINS)))
            raw = ','.join('tyumen:first_instance:' + d for d in old.split(',')) if old else ''
    return _checked_selection(region, raw)
