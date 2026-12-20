// Настройки территории. Основной и резервный адреса обслуживает один региональный API.
window.REGION_FRONT = {
  PUSH_WORKER_URL: "https://api-ural.delosud.ru",
  PUSH_WORKER_FALLBACKS: ["https://api2-ural.delosud.ru"],
  VAPID_PUBLIC_KEY: 'BHjYv0QmRYDkdwqvERpsbWi8wWkmwqMkn78Q-TN9gK7awAVjeQ7u2LebeUKFyiT_BTlJOVD3YB6E3MLUKe43d7k',
  // Подпись региона в шапке до загрузки данных (данные перекрывают её
  // значением name_short из блока region).
  REGION_LABEL: 'ЕКБ + ЯНАО',
  // Неймспейс localStorage территории: фронты живут на одном origin
  // github.io, без префикса звёзды/заметки/owner-секрет перемешивались бы
  // с ХМАО в общем браузере. app.js (lsKey) добавит 'ural:' ко всем ключам
  // и один раз скопирует исторические bare-значения в неймспейс.
  STORAGE_NS: 'ural',
};
