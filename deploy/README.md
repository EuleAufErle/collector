# Веб-версия Collector на VPS

Инструкция для агента, у которого уже есть разрешённый SSH-доступ к VPS. Схема рассчитана на Debian или Ubuntu с systemd и постоянным публичным IPv4. Nginx принимает HTTPS для самого IP, Certbot выпускает и обновляет сертификат, Python-веб-сервис слушает `127.0.0.1:8080`. Collector проверяет логин и ключ локально.

## 1. Проверить исходные данные

Перед работой получите IP VPS, согласованные доски для коллектора и email владельца для учётной записи Let's Encrypt. Уточните, где уже установлены Collector и его каталог данных. Для существующей установки определите фактические пути из `systemctl cat collector.service`, прежде чем подставлять пути из шаблонов. Оба сервиса должны читать одну базу и общий конфиг.

```bash
python3 --version
python3 -c 'import sqlite3; print(sqlite3.sqlite_version)'
sudo ss -lntp
sudo systemctl list-unit-files 'collector*' 'nginx*'
```

Нужны Python 3.11+, SQLite 3.38+ и внешний доступ к TCP 80 и 443. Оставьте SSH доступным по согласованным правилам сервера. Порт 8080 используется только на loopback. Если 80 или 443 уже обслуживает прокси, встройте конфигурацию в него и согласуйте выбор сайта по умолчанию на 443. Подключение по голому IP может приходить без имени сайта в TLS, поэтому шаблон объявляет Collector сайтом по умолчанию на этом порту.

Для действующего архива сохраните копии конфигурации, используемых unit-файлов, настроек прокси и согласованный снимок SQLite перед обновлением. Для снимка работающей базы используйте `sqlite3 /путь/collector.sqlite '.backup /защищённый/путь/collector.sqlite'` с правами на чтение базы и запись копии. Оригиналы хранятся под `media/`, в резервной копии архива они нужны вместе со снимком БД. Для массового копирования лучше использовать запланированное окно или снимок тома.

## 2. Установить Collector и зависимости

Примеры используют `/opt/media-collector` для кода и `/var/lib/media-collector` для экземпляра. В папке экземпляра лежат `collector.yaml` и `data/`. В командах ниже `RELEASE_DIR` указывает на копию релиза, включающую папку `collector/web`.

```bash
sudo apt-get update
sudo apt-get install python3 python3-venv nginx sqlite3 rsync
getent passwd collector >/dev/null || sudo useradd --system --user-group \
  --home-dir /var/lib/media-collector --shell /usr/sbin/nologin collector

APP=/opt/media-collector
INSTANCE=/var/lib/media-collector
DATA="$INSTANCE/data"
sudo install -d -o root -g root -m 0755 "$APP"
sudo install -d -o collector -g collector -m 0700 "$INSTANCE"
sudo rsync -a --chown=root:root \
  "$RELEASE_DIR/collector" "$RELEASE_DIR/deploy" "$RELEASE_DIR/pyproject.toml" \
  "$RELEASE_DIR/README.md" "$RELEASE_DIR/collector.example.yaml" "$APP/"
sudo python3 -m venv "$APP/.venv"
sudo "$APP/.venv/bin/python" -m pip install "$APP[web]"
sudo "$APP/.venv/bin/python" -m pip check
```

Для новой установки `init` создаст конфиг с пустым списком источников. Добавьте свои доски, сверяясь с `collector.example.yaml`. При обновлении сохраните действующий конфиг в `$INSTANCE/collector.yaml`. Если база `collector.sqlite` лежит прямо в `$INSTANCE` или в отдельном каталоге, сначала остановите сборщик, веб и бота и сделайте согласованную копию. Перенесите базу со всеми её файлами, оригиналами, архивами и веб-сессиями в `$DATA`. Затем выполните `init` для регистрации экземпляра и миграции схемы. Относительный путь к FFmpeg в перенесённом YAML при необходимости обновите.

Если владелец указал строки для отбора тредов, внесите их в `sources[].thread_include` у соответствующего источника 4chan. Достаточно совпадения одной строки в заголовке или первом сообщении.

```bash
sudo -u collector "$APP/.venv/bin/collector" init "$INSTANCE"
sudo -u collector sh -c 'cd "$1" && "$2" status' sh "$INSTANCE" "$APP/.venv/bin/collector"
```

## 3. Настроить вход владельца

В защищённом интерактивном терминале запустите команду и введите ключ владельца дважды. Команда принимает ключ длиной 16–256 байт UTF-8 и возвращает хэш. Для автоматизации `hash-key --stdin` принимает одну строку из файла секрета или закрытого канала. Секретный ключ передаётся владельцу по согласованному защищённому каналу. В команды, журналы, историю оболочки и отчёт помещайте только результаты проверок, без ключа, cookies и заголовков авторизации.

```bash
sudo "$APP/.venv/bin/collector" web hash-key
```

Добавьте в общий `collector.yaml` созданный хэш. Пример ниже схематичен, строку с многоточием нужно заменить.

```yaml
web:
  auth:
    login: owner
    key_hash: '$argon2id$...'
```

Установите для файла владельца `collector:collector` и права `0600`. Команда проверки читает настройки и данные перед запуском веб-сервиса.

```bash
sudo chown collector:collector "$INSTANCE/collector.yaml"
sudo chmod 0600 "$INSTANCE/collector.yaml"
sudo -u collector sh -c 'cd "$1" && "$2" web check' sh "$INSTANCE" "$APP/.venv/bin/collector"
```

## 4. Запустить сервисы на VPS

Используйте обновлённые unit-файлы с `WorkingDirectory`, указывающим на папку экземпляра. Для нестандартного расположения измените `WorkingDirectory`, `ReadOnlyPaths` в веб-сервисе и параметры доступа к каталогу состояния. Если нужен Telegram, установите зависимости `[telegram]`, настройте токен в YAML и установите `collector-telegram.service` с тем же `WorkingDirectory`.

```bash
sudo install -m 0644 "$APP/deploy/collector.service" /etc/systemd/system/collector.service
sudo install -m 0644 "$APP/deploy/collector-web.service" /etc/systemd/system/collector-web.service
sudo systemd-analyze verify /etc/systemd/system/collector{,-web}.service
sudo systemctl daemon-reload
sudo systemctl enable --now collector.service collector-web.service
sudo systemctl is-active collector.service collector-web.service
sudo ss -lntp 'sport = :8080'
curl --silent --show-error --output /dev/null --write-out '%{http_code}\n' \
  http://127.0.0.1:8080/api/media
```

Ожидайте `127.0.0.1:8080` в выводе `ss` и `401` от API. При ошибке смотрите `sudo journalctl -u collector-web.service -n 100 --no-pager`. При обновлении уже запущенного веб-сервиса примените новые настройки командой `sudo systemctl restart collector-web.service`.

## 5. Выпустить сертификат на IP и включить HTTPS

В этой схеме Certbot работает в отдельном окружении. Версия 5.4 или новее поддерживает выпуск IP-сертификата через каталог проверки HTTP. Let's Encrypt выдаёт такие сертификаты примерно на шесть дней. [Инструкция Let's Encrypt по сертификатам на IP](https://letsencrypt.org/2026/03/11/shorter-certs-certbot)

Задайте `COLLECTOR_IP` и `COLLECTOR_ACME_EMAIL` значениями для этого VPS. Проверка ниже допускает только реальный публичный IPv4. Оставьте в firewall доступ к HTTP для проверки Let's Encrypt и к HTTPS для просмотра. Порт 80 используется для проверки и перенаправления браузера.

```bash
python3 -c 'import ipaddress, sys; a=ipaddress.IPv4Address(sys.argv[1]); sys.exit(not (a.is_global and not a.is_multicast))' "$COLLECTOR_IP"
sudo python3 -m venv /opt/collector-certbot
sudo /opt/collector-certbot/bin/python -m pip install 'certbot>=5.4,<6'
sudo /opt/collector-certbot/bin/certbot --version
sudo install -d -m 0755 /var/www/collector-acme/.well-known/acme-challenge

sed "s/__COLLECTOR_IP__/$COLLECTOR_IP/g" "$APP/deploy/collector-http.nginx.conf" \
  | sudo tee /etc/nginx/conf.d/collector-http.conf >/dev/null
sudo nginx -t
sudo systemctl enable --now nginx
sudo systemctl reload nginx
```

Сначала запросите пробный сертификат с отдельным именем. При успехе выпустите доверенный сертификат, предварительно убедившись, что владелец согласовал условия удостоверяющего центра.

```bash
CERTBOT=/opt/collector-certbot/bin/certbot
sudo "$CERTBOT" certonly --staging --cert-name collector-ip-staging \
  --non-interactive --agree-tos --email "$COLLECTOR_ACME_EMAIL" \
  --preferred-profile shortlived --webroot -w /var/www/collector-acme \
  --ip-address "$COLLECTOR_IP"
sudo "$CERTBOT" certonly --cert-name collector-ip \
  --non-interactive --agree-tos --email "$COLLECTOR_ACME_EMAIL" \
  --preferred-profile shortlived --webroot -w /var/www/collector-acme \
  --ip-address "$COLLECTOR_IP"

sed "s/__COLLECTOR_IP__/$COLLECTOR_IP/g" "$APP/deploy/collector-https.nginx.conf" \
  | sudo tee /etc/nginx/conf.d/collector-https.conf >/dev/null
sudo nginx -t
sudo systemctl reload nginx
```

Если проверка не проходит, проверьте внешний TCP 80 и какой блок Nginx обслуживает `Host` с IP. Для диагностики сертификата проверьте `sudo "$CERTBOT" certificates` и `sudo openssl x509 -in /etc/letsencrypt/live/collector-ip/fullchain.pem -noout -dates -ext subjectAltName`. В расширении должен быть IP VPS.

## 6. Включить обновление сертификата

Шаблон таймера дважды в сутки проверяет этот сертификат. После успешного обновления hook проверяет конфигурацию Nginx и заставляет его загрузить новые файлы. Если на сервере уже действует расписание для того же Certbot и сертификата, используйте одно расписание и проверьте наличие hook.

```bash
sudo install -m 0755 "$APP/deploy/collector-reload-nginx" /usr/local/sbin/collector-reload-nginx
sudo install -m 0644 "$APP/deploy/collector-renew.service" /etc/systemd/system/collector-renew.service
sudo install -m 0644 "$APP/deploy/collector-renew.timer" /etc/systemd/system/collector-renew.timer
sudo systemctl daemon-reload
sudo "$CERTBOT" renew --dry-run --run-deploy-hooks --cert-name collector-ip \
  --deploy-hook /usr/local/sbin/collector-reload-nginx
sudo systemctl enable --now collector-renew.timer
sudo systemctl list-timers collector-renew.timer
```

Сохраните срок действия сертификата и время следующего запуска таймера в отчёт. Ошибки обновления смотрите через `sudo journalctl -u collector-renew.service`.

## 7. Приёмка с внешнего устройства

Проверяйте доверие браузера к сертификату по `https://<IP>` или с помощью `curl` с проверкой сертификата по умолчанию. Следующие запросы выполняйте с устройства вне VPS, чтобы подтвердить публичную маршрутизацию. Для запроса файла подставьте ID реально сохранённого объекта.

```bash
curl -sS -o /dev/null -w '%{http_code}\n' "http://$COLLECTOR_IP/"                # 308
curl -sS -o /dev/null -w '%{http_code}\n' "https://$COLLECTOR_IP/"               # 303
curl -sS -o /dev/null -w '%{http_code}\n' "https://$COLLECTOR_IP/login"          # 200
curl -sS -o /dev/null -w '%{http_code}\n' "https://$COLLECTOR_IP/api/media"      # 401
curl -sS -I -H 'Range: bytes=0-15' "https://$COLLECTOR_IP/media/$MEDIA_ID/content" # 401
```

В браузере сначала проверьте ошибку входа с неверным ключом, затем вход владельца. Откройте изображение и, при наличии в архиве, видео в поддерживаемом браузером формате. Поставьте оценку, проверьте её в истории и в галерее после обновления страницы, сохраните теги. Скопируйте прямую ссылку на файл и проверьте отказ в приватном окне и после выхода. Для видео проверьте перемотку. Если архив пуст, проверьте вход и пустую галерею, дождитесь первой загрузки для проверки медиа. Внешнее соединение к порту `8080` должно отклоняться.

При `403` во время входа обновите форму и сверьте `Host` и `X-Forwarded-Proto` в прокси с адресом в браузере. При `429` дождитесь паузы из заголовка `Retry-After`. Обычная сессия владельца действует 24 часа или до выхода.

Отчёт владельцу включает адрес, статус сервисов, срок сертификата, результат проверки обновления и результаты этих сценариев. Секреты и содержимое архива в отчёт не включаются.

## Обновление ключа, эксплуатация и откат

- При замене ключа получите новый хэш, замените `web.auth.key_hash`, выполните `web check` и перезапустите `collector-web.service`. После перезапуска прежние сессии перестают работать. Серверные сессии хранятся в `web-sessions.sqlite`, а разметка — в `collector.sqlite`.
- Миниатюры хранятся в `web-previews/`, их можно заново построить из оригиналов. При очистке кеша остановите веб-сервис и проверьте точный путь к `web-previews`. Оригиналы остаются в `media/`. Для видео используется типовой значок, а сам файл воспроизводится в просмотрщике.
- Для закрытия публичного доступа остановите и отключите `collector-web.service`, выведите из активной конфигурации два файла Nginx Collector и после `nginx -t` перезагрузите конфигурацию. Отключите отдельный таймер Collector, если адрес выводится из эксплуатации. Сборщик может продолжать работу отдельно.
- Перед обновлением схемы остановите все запущенные сервисы экземпляра и сохраните согласованную копию его папки. Выполните `collector init "$INSTANCE"` перед `collector web check`. Для отката потребуется копия архива до миграции.
