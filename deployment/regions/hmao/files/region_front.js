// Настройки территории. Основной и резервный адреса обслуживает один региональный API.
window.REGION_FRONT = {
  PUSH_WORKER_URL: "https://api-hmao.delosud.ru",
  PUSH_WORKER_FALLBACKS: ["https://api2-hmao.delosud.ru"],
  VAPID_PUBLIC_KEY: 'BOQM36gf407_Ebe_r-eDOJ8pjrlhhFlNefhwzmZMRdpgj6DPogIkmcWWxzoeDSlK9fzdNanoMYBLEQfKHg9cHNU',
  // Подпись региона в шапке до загрузки данных (данные перекрывают её
  // значением name_short из блока region).
  REGION_LABEL: 'ХМАО-Югра',
  // STORAGE_NS — неймспейс localStorage территории (фронты живут на одном
  // origin github.io, хранилище общее). Эталон ХМАО NS НЕ задаёт: его ключи
  // исторические, без префикса. Форк территории ОБЯЗАН задать свой короткий
  // идентификатор (например, 'ural') — иначе его звёзды/заметки перемешаются
  // с ХМАО в общем браузере. Обрабатывается в app.js (lsKey + одноразовая
  // миграция-копия bare-ключей в неймспейс).
  // STORAGE_NS: 'ural',
};
