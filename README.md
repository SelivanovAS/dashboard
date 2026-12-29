# СберСуд — общая программа

<!-- author: Александр Селиванов -->

С 29 декабря 2026 года все четыре территории ведут картотеки на сервере.
Суды, дела, права доступа и подписки каждой территории хранятся раздельно.
Привычные закладки и значки приложения можно оставить.

| Территория | Код `REGION` | Основной вход | Старая закладка |
|---|---|---|---|
| ХМАО | `hmao` | [delosud.ru/hmao/](https://delosud.ru/hmao/) | [GitHub Pages](https://selivanovas.github.io/dashboard/) |
| Свердловская область и ЯНАО | `sverdlovsk_yanao` | [delosud.ru/ural/](https://delosud.ru/ural/) | [GitHub Pages](https://selivanovas.github.io/dashboard-ural/) |
| Республика Башкортостан | `bashkortostan` | [delosud.ru/bashkortostan/](https://delosud.ru/bashkortostan/) | [GitHub Pages](https://selivanovas.github.io/dashboard-bashkortostan/) |
| Тюменская область | `tyumen` | [delosud.ru/tyumen/](https://delosud.ru/tyumen/) | [GitHub Pages](https://selivanovas.github.io/dashboard-tyumen/) |

## Сопровождение

- [Как устроена рабочая система, как проверить выпуск и восстановить данные](docs/Общая_программа.md)
- [Техническая документация](docs/technical/README.md) и [правила работы](AGENTS.md)
- [История изменений](docs/history/README.md)

Здесь ведётся разработка в `SelivanovAS/dashboard`, ветка `codex/program`.
В региональных `main` сохранены страницы для прежних закладок и история.
Свежесть данных проверяют по публикации сайта и журналу соответствующей территории.

29 декабря 2026 года в общий источник включены обе установленные версии
интерфейса и отдельный [серверный API](deployment/api/). Профили автоматически
выбирают файлы своей территории. [Как собрать обе части из одного коммита](docs/Общая_программа.md#сборка-из-одного-коммита).

Прямой перенос `codex/program` в `main` или на рабочий сервер опасен для картотек.
Рабочие данные, очереди, квитанции и секреты в исходную ветку не включаются.
