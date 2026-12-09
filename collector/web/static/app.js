'use strict';

const find = selector => document.querySelector(selector);
const findAll = selector => [...document.querySelectorAll(selector)];
const csrf = find('meta[name="csrf-token"]').content;
const labels = { new: 'Без оценки', yes: 'Актуально', no: 'Неактуально' };
const dates = new Intl.DateTimeFormat('ru-RU', {
  day: 'numeric', month: 'short', year: 'numeric', hour: '2-digit', minute: '2-digit',
});
const numbers = new Intl.NumberFormat('ru-RU', { maximumFractionDigits: 1 });
const plurals = new Intl.PluralRules('ru-RU');
const boards = new Map();
const gallery = { items: [], cursor: null, request: null, stale: true, review: '' };
const selected = new Map();
const selectionLimit = 250;
let batchBusy = false;
let tileScale = 1;
try {
  const saved = localStorage.getItem('collector.tile-scale');
  if (['0', '1', '2'].includes(saved)) tileScale = Number(saved);
} catch { /* The current tab still supports preview resizing. */ }
let page = '';
let viewer = null;
let listPosition = [];
let galleryFocus = null;
let statusRequest;
let nextArchive;
let archiveRequest;
let searchTimer;

class RequestError extends Error {
  constructor(status) {
    super(String(status));
    this.status = status;
  }
}

async function request(path, { method = 'GET', body, signal, binary = false } = {}) {
  const headers = { Accept: 'application/json' };
  if (method !== 'GET') headers['X-CSRF-Token'] = csrf;
  if (body !== undefined) headers['Content-Type'] = 'application/json';
  const response = await fetch(path, {
    method, headers, signal, cache: 'no-store',
    body: body === undefined ? undefined : JSON.stringify(body),
  });
  if (response.status === 401 || (response.redirected && new URL(response.url).pathname === '/login')) {
    window.location.replace('/login');
    throw new DOMException('Session ended', 'AbortError');
  }
  if (!response.ok) throw new RequestError(response.status);
  if (response.status === 204) return null;
  if (binary) return { blob: await response.blob(), exportId: response.headers.get('X-Collector-Export-Id') };
  return response.json();
}

function el(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

function icon(mark) {
  const node = el('span', mark, 'cp-glyph');
  node.setAttribute('aria-hidden', 'true');
  return node;
}

function rating(file) {
  if (file.is_relevant === true || file.is_relevant === 1) return 'yes';
  if (file.is_relevant === false || file.is_relevant === 0) return 'no';
  return 'new';
}

function kind(file) {
  if (file.media_type?.startsWith('image/')) return 'image';
  if (file.media_type?.startsWith('video/')) return 'video';
  return 'other';
}

function date(value) {
  if (value === null || value === undefined || value === '') return '';
  const timestamp = new Date(value);
  return Number.isNaN(timestamp.getTime()) ? '' : dates.format(timestamp);
}

function size(bytes) {
  if (typeof bytes !== 'number' || bytes < 0) return '';
  const units = ['Б', 'КБ', 'МБ', 'ГБ', 'ТБ'];
  let index = 0;
  while (bytes >= 1024 && index < units.length - 1) {
    bytes /= 1024;
    index += 1;
  }
  return numbers.format(bytes) + ' ' + units[index];
}

const booruTypes = new Set(['rule34', 'e621']);

function source(type, board, sourceId) {
  if (board) return [type, '/' + board + '/'].filter(Boolean).join(' · ');
  if (booruTypes.has(type) && sourceId) return type + ' · ' + sourceId;
  return type || '';
}

function mediaPath(id, operation) {
  return '/media/' + encodeURIComponent(id) + '/' + operation;
}

function filename(file) {
  return file.name || 'Файл ' + file.id;
}

function retentionLabel(file) {
  if (file.retention_state === 'archived') return 'В архиве';
  if (file.retention_state === 'deleted') return 'Удалён · метаданные сохранены';
  return file.deletion_requested_at ? 'К удалению' : '';
}

function updateBoards(entries) {
  for (const item of entries) {
    if (item.board && item.source_type) {
      const key = item.source_type + ':' + item.board;
      boards.set(key, source(item.source_type, item.board));
    } else if (booruTypes.has(item.source_type) && item.source_id) {
      const key = item.source_type + '::' + item.source_id;
      boards.set(key, source(item.source_type, null, item.source_id));
    }
  }
  const select = find('[data-board]');
  const previous = select.value;
  const options = [new Option('Все источники', '')];
  const sorted = [...boards].sort((left, right) => left[1].localeCompare(right[1], 'ru'));
  for (const [value, label] of sorted) options.push(new Option(label, value));
  select.replaceChildren(...options);
  select.value = previous;
}

function card(file) {
  const tile = find('[data-tile]').content.firstElementChild.cloneNode(true);
  tile.dataset.open = file.id;
  const state = retentionLabel(file);
  tile.setAttribute('aria-label', [filename(file), labels[rating(file)], state].filter(Boolean).join(', '));
  tile.dataset.marked = String(Boolean(file.deletion_requested_at));
  tile.querySelector('strong').textContent = filename(file);
  tile.querySelector('small').textContent = [
    source(file.source_type, file.board, file.source_id), date(file.first_saved_at), retentionLabel(file),
  ].filter(Boolean).join(' · ');

  const marker = tile.querySelector('.cp-dot');
  const fileRating = rating(file);
  marker.dataset.state = fileRating;
  if (fileRating !== 'new') {
    marker.append(el('span', fileRating === 'yes' ? '✓' : '×', 'cp-rating-mark'));
  }

  const fileKind = kind(file);
  tile.querySelector('[data-thumb-placeholder]').append(icon({ image: '◇', video: '▶', other: '▤' }[fileKind]));
  tile.querySelector('[data-video-badge]').hidden = fileKind !== 'video';
  const preview = tile.querySelector('img');
  preview.hidden = fileKind === 'other' || file.retention_state !== 'original';
  preview.addEventListener('error', () => { preview.hidden = true; }, { once: true });
  if (!preview.hidden) preview.src = mediaPath(file.id, 'preview');

  const wrapper = el('div', undefined, 'cp-tile-wrapper');
  const label = el('label', undefined, 'cp-tile-select');
  const checkbox = el('input');
  checkbox.type = 'checkbox';
  checkbox.checked = selected.has(file.id);
  checkbox.disabled = batchBusy;
  checkbox.setAttribute('aria-label', 'Выбрать ' + filename(file));
  checkbox.addEventListener('change', () => {
    if (!checkbox.checked) selected.delete(file.id);
    else if (selected.size < selectionLimit) selected.set(file.id, file.size);
    else {
      checkbox.checked = false;
      setFeedback('[data-batch-feedback]', 'За один раз можно выбрать до ' + selectionLimit + ' файлов.', true);
    }
    drawSelection();
  });
  label.append(checkbox);
  wrapper.append(tile, label);
  if (file.deletion_requested_at) wrapper.append(el('span', 'К удалению', 'cp-retention-badge'));
  return wrapper;
}

function setTileScale(scale) {
  tileScale = Math.max(0, Math.min(2, scale));
  find('[data-grid]').dataset.scale = String(tileScale);
  find('[data-tile-size="-1"]').disabled = tileScale === 0;
  find('[data-tile-size="1"]').disabled = tileScale === 2;
  try {
    localStorage.setItem('collector.tile-scale', String(tileScale));
  } catch { /* Only persistence is unavailable. */ }
}

function galleryMessage(title, text = '', retry = false) {
  find('[data-gallery-message]').hidden = !title;
  find('[data-gallery-title]').textContent = title;
  find('[data-gallery-text]').textContent = text;
  find('[data-retry-gallery]').hidden = !retry;
}

function drawGallery() {
  const { items, cursor } = gallery;
  const focused = document.activeElement?.dataset.open;
  find('[data-grid]').replaceChildren(...items.map(card));
  drawSelection();
  const unreviewed = items.filter(item => rating(item) === 'new').length;
  const noun = { one: 'файл', few: 'файла', many: 'файлов' }[plurals.select(items.length)] || 'файлов';
  find('[data-count]').textContent = items.length
    ? (cursor ? 'Показано ' : '') + items.length + ' ' + noun + (unreviewed ? ' · ' + unreviewed + ' без оценки' : '')
    : '';
  find('[data-more]').hidden = !cursor;
  if (items.length) {
    galleryMessage('');
  } else if (gallery.review || find('[data-search]').value.trim() || find('[data-board]').value
             || find('[data-kind]').value || find('[data-storage]').value) {
    galleryMessage('Медиа не найдены', 'Измените фильтры или запрос.');
  } else {
    galleryMessage('Архив пока пуст', 'Загруженные файлы появятся здесь.');
  }
  if (page === 'gallery' && (focused || galleryFocus)) {
    focusGalleryItem(galleryFocus || focused);
    galleryFocus = null;
  }
}

function drawSelection() {
  const total = [...selected.values()].reduce((sum, bytes) => sum + bytes, 0);
  find('[data-batch-toolbar]').hidden = selected.size === 0;
  find('[data-select-loaded]').disabled = batchBusy || !gallery.items.length;
  find('[data-selection-count]').textContent = 'Выбрано ' + selected.size + ' · ' + size(total);
  for (const control of findAll('[data-batch], [data-clear-selection], .cp-tile-select input')) {
    control.disabled = batchBusy;
  }
}

async function applyBatch(action) {
  if (!selected.size || batchBusy) return;
  if (action === 'mark' && !window.confirm(
    'Пометить выбранные файлы к удалению? Collector может окончательно удалить их после архивации.',
  )) return;
  batchBusy = true;
  drawSelection();
  setFeedback('[data-batch-feedback]', action === 'export' ? 'Готовим ZIP…' : 'Сохраняем изменения…');
  const ids = [...selected.keys()];
  try {
    if (action === 'export') {
      const { blob, exportId } = await request('/api/media/export', { method: 'POST', body: { ids }, binary: true });
      const url = URL.createObjectURL(blob);
      const link = el('a');
      link.href = url;
      link.download = exportId ? 'collector-' + exportId + '.zip' : 'collector-export.zip';
      link.click();
      setTimeout(() => URL.revokeObjectURL(url), 30_000);
      setFeedback('[data-batch-feedback]', 'ZIP готов.');
    } else {
      const result = await request('/api/media/batch', { method: 'POST', body: { ids, action } });
      selected.clear();
      await loadGallery();
      setFeedback('[data-batch-feedback]', 'Обновлено: ' + result.updated + ' · пропущено: ' + result.skipped);
    }
  } catch (error) {
    if (error.name !== 'AbortError') setFeedback('[data-batch-feedback]', 'Не удалось выполнить действие.', true);
  } finally {
    batchBusy = false;
    drawSelection();
  }
}

function focusGalleryItem(id) {
  const tile = findAll('[data-open]').find(node => node.dataset.open === String(id));
  (tile || find('[data-search]')).focus();
}

async function loadGallery(append = false) {
  const cursor = append ? gallery.cursor : null;
  if (append && (!cursor || gallery.request)) return;
  gallery.request?.abort();
  const controller = new AbortController();
  gallery.request = controller;
  const more = find('[data-more]');
  more.disabled = true;
  if (append) {
    more.textContent = 'Загружаем…';
  } else {
    gallery.cursor = null;
    gallery.items = [];
    gallery.stale = false;
    find('[data-grid]').replaceChildren();
    find('[data-count]').textContent = '';
    more.hidden = true;
    more.textContent = 'Показать ещё';
    galleryMessage('Загружаем галерею…');
  }
  const params = new URLSearchParams({ limit: '24' });
  const [sourceType, board, sourceId] = find('[data-board]').value.split(':', 3);
  for (const [name, value] of Object.entries({
    q: find('[data-search]').value.trim(),
    board,
    source_type: sourceType,
    source_id: sourceId,
    kind: find('[data-kind]').value,
    storage: find('[data-storage]').value,
    review: gallery.review,
    cursor,
  })) {
    if (value) params.set(name, value);
  }
  try {
    const result = await request('/api/media?' + params, { signal: controller.signal });
    if (gallery.request !== controller) return;
    const found = new Set(gallery.items.map(item => item.id));
    gallery.items = gallery.items.concat(result.items.filter(item => !found.has(item.id)));
    gallery.cursor = result.next_cursor;
    updateBoards(result.items);
    drawGallery();
  } catch (error) {
    if (gallery.request === controller && error.name !== 'AbortError') {
      if (append) more.textContent = 'Повторить загрузку';
      else galleryMessage('Не удалось загрузить галерею', 'Попробуйте ещё раз.', true);
    }
  } finally {
    if (gallery.request === controller) {
      gallery.request = null;
      more.disabled = false;
      if (more.textContent === 'Загружаем…') more.textContent = 'Показать ещё';
    }
  }
}

function setFeedback(selector, message, failed = false) {
  const field = find(selector);
  field.textContent = message;
  field.dataset.error = String(failed);
}

function emptyMedia(title, text = '') {
  const box = el('div', undefined, 'cp-empty');
  box.append(icon('◇'), el('h2', title));
  if (text) box.append(el('p', text));
  return box;
}

function drawMedia(file) {
  const target = find('[data-media]');
  if (file.retention_state === 'archived' || file.retention_state === 'deleted') {
    const archived = file.retention_state === 'archived';
    target.replaceChildren(emptyMedia(archived ? 'Файл в архиве' : 'Файл удалён',
      archived ? 'Оригинал можно скачать из архива.' : 'Публикации и разметка доступны.'));
    return;
  }
  const type = kind(file);
  if (type === 'other') {
    target.replaceChildren(emptyMedia('Предпросмотр недоступен', 'Скачайте файл, чтобы открыть его.'));
    return;
  }
  const media = el(type === 'video' ? 'video' : 'img');
  if (type === 'video') {
    media.controls = true;
    media.playsInline = true;
    media.preload = 'none';
    media.poster = mediaPath(file.id, 'preview');
    media.setAttribute('aria-label', filename(file));
  } else {
    media.alt = filename(file);
  }
  media.addEventListener('error', () => {
    if (target.contains(media)) {
      target.replaceChildren(emptyMedia(
        type === 'video' ? 'Видео недоступно для воспроизведения' : 'Не удалось открыть изображение',
        'Попробуйте скачать оригинал.',
      ));
    }
  }, { once: true });
  media.src = mediaPath(file.id, 'content');
  target.replaceChildren(media);
}

function drawRating(view) {
  const current = view.file ? rating(view.file) : '';
  const badge = find('[data-current-rating]');
  badge.dataset.state = current;
  badge.textContent = labels[current] || '';
  badge.hidden = !current;
  for (const button of findAll('[data-rate]')) {
    button.disabled = !view.file || view.busy;
    button.setAttribute('aria-pressed', String(button.dataset.rate === current));
  }
}

function drawTags(view) {
  const tagList = find('[data-tags]');
  const input = find('[data-tag]');
  input.disabled = !view.file || view.busy;
  find('[data-add-tag]').disabled = input.disabled;
  find('[data-save-tags]').disabled = input.disabled || !hasTagEdits(view);
  const tags = view.draft.map(tag => {
    const button = el('button', tag);
    button.type = 'button';
    button.disabled = view.busy;
    button.dataset.removeTag = tag;
    button.setAttribute('aria-label', 'Убрать тег ' + tag);
    button.append(icon('×'));
    return button;
  });
  if (!tags.length && view.file) tags.push(el('small', 'Тегов пока нет'));
  tagList.replaceChildren(...tags);
}

function hasTagEdits(view) {
  return JSON.stringify(view.draft) !== JSON.stringify(view.file?.tags || []);
}

function updateDetail(view, file, keepDraft = false) {
  const preserve = keepDraft && hasTagEdits(view);
  view.file = file;
  if (!preserve) {
    view.draft = [...(file.tags || [])];
    view.draftVersion = file.tag_session_id || 0;
  }
}

function detailRow(title, details, text) {
  const row = el('div');
  row.append(el('strong', title));
  if (details) row.append(el('small', details));
  if (text) row.append(el('p', text));
  return row;
}

function safeExternalURL(value) {
  try {
    const url = new URL(value);
    if (['http:', 'https:'].includes(url.protocol) && !url.username && !url.password) return url.href;
  } catch {
    return null;
  }
  return null;
}

function publication(post) {
  const row = detailRow(
    source(post.source_type, post.board, post.source_id) || 'Источник',
    [
      post.thread ? 'Тред ' + post.thread : '',
      post.post ? 'Пост ' + post.post : '',
      date(post.source_created_at),
    ].filter(Boolean).join(' · '),
    post.source_text,
  );
  if (post.artists?.length) row.append(el('p', 'Авторы · ' + post.artists.join(', ')));
  if (post.tags?.length) {
    const tags = el('details');
    tags.append(el('summary', 'Теги площадки'), el('p', post.tags.join(', ')));
    row.append(tags);
  }
  const url = safeExternalURL(post.source_url);
  if (url) {
    const link = el('a', 'Открыть публикацию');
    link.href = url;
    link.target = '_blank';
    link.rel = 'noopener noreferrer';
    row.append(link);
  }
  return row;
}

function historyRow(event) {
  const title = event.kind === 'review' ? labels[rating(event)] : 'Теги сохранены';
  return detailRow(title, date(event.created_at), event.tags?.join(', '));
}

function exportRow(entry) {
  const destination = { web: 'Браузер', telegram: 'Telegram', cold: 'Холодное хранилище' };
  const confirmed = { web: 'Передано в браузер', telegram: 'Доставлено в чат', cold: 'Копия проверена' };
  const delivery = { delivered: confirmed[entry.destination], unconfirmed: 'Доставка не подтверждена',
    prepared: 'Доставка не завершена', failed: 'Ошибка выгрузки' };
  const receipt = entry.destination === 'telegram' && entry.receipt?.message_id
    ? 'Чат ' + entry.target + ' · сообщение ' + entry.receipt.message_id : '';
  const details = [date(entry.completed_at || entry.requested_at), delivery[entry.state],
    entry.includes_file ? '' : 'Только метаданные', receipt,
    entry.source_archive_id ? 'Локальный архив №' + entry.source_archive_id : ''];
  const row = detailRow(destination[entry.destination], details.filter(Boolean).join(' · '), entry.filename);
  row.append(el('small', 'Выгрузка ' + entry.export_id + ' · часть ' + entry.part));
  return row;
}

function drawSection(view) {
  for (const button of findAll('[data-section]')) {
    button.setAttribute('aria-pressed', String(button.dataset.section === view.section));
  }
  for (const panel of findAll('[data-panel]')) panel.hidden = panel.dataset.panel !== view.section;
  if (view.section === 'tags') drawTags(view);
  if (view.section === 'posts') {
    const rows = view.file?.occurrences?.map(publication) || [];
    if (!rows.length) rows.push(detailRow(view.file ? 'Публикаций пока нет' : 'Загружаем публикации…'));
    find('[data-panel="posts"]').replaceChildren(...rows);
  }
  if (view.section === 'history') {
    const events = [
      ...(view.file?.history || []).map(event => [event.created_at, historyRow(event)]),
      ...(view.file?.export_history || []).map(entry => [entry.completed_at || entry.requested_at, exportRow(entry)]),
    ];
    const rows = events.sort(([a], [b]) => b - a).map(([, row]) => row);
    if (!rows.length) rows.push(detailRow(view.file ? 'Пока без изменений' : 'Загружаем историю…'));
    find('[data-panel="history"]').replaceChildren(...rows);
  }
}

function updateViewerPosition(view) {
  const index = listPosition.indexOf(view.id);
  find('[data-prev]').disabled = index <= 0;
  find('[data-next]').disabled = index < 0 || index === listPosition.length - 1;
  find('[data-position]').textContent = index >= 0 ? (index + 1) + ' из ' + listPosition.length : '';
}

function drawViewer(view) {
  const file = view.file;
  find('[data-filename]').textContent = file ? filename(file) : '';
  find('[data-filemeta]').textContent = file ? [
    size(file.size), source(file.source_type, file.board, file.source_id), date(file.first_saved_at), retentionLabel(file),
  ].filter(Boolean).join(' · ') : '';
  const download = find('[data-download]');
  download.hidden = !file || file.retention_state === 'deleted';
  if (file) download.href = mediaPath(view.id, 'download');
  const restore = find('[data-restore]');
  restore.hidden = file?.retention_state !== 'archived';
  restore.disabled = view.restoreSending || file?.restore_state === 'pending';
  const feedback = find('[data-restore-feedback]');
  const restoreErrors = {
    originals_quota: 'Освободите место в бюджете оригиналов ниже порога 95% и повторите.',
    archive_unavailable: 'Архив уже недоступен.',
    restore_io: 'Не удалось прочитать архив или сохранить оригинал. Проверьте журнал сборщика.',
  };
  const message = view.restoreMessage || (file?.retention_state === 'archived'
    ? (file.restore_state === 'pending' ? 'В очереди на восстановление. Нужен запущенный сборщик.'
      : restoreErrors[file.restore_error] || '')
    : '');
  feedback.hidden = !message;
  setFeedback('[data-restore-feedback]', message, view.restoreFailed || file?.restore_state === 'failed');
  drawRating(view);
  drawSection(view);
}

async function loadDetail(view, { keepDraft = false } = {}) {
  const file = await request('/api/media/' + view.id, { signal: view.controller.signal });
  if (viewer !== view) return;
  const mediaChanged = view.file?.retention_state !== file.retention_state;
  updateDetail(view, file, keepDraft);
  if (mediaChanged) drawMedia(file);
  drawViewer(view);
}

async function pollRestore(view) {
  if (view.restorePolling) return;
  view.restorePolling = true;
  try {
    while (viewer === view && view.file?.restore_state === 'pending' && view.file.retention_state === 'archived') {
      await new Promise(resolve => setTimeout(resolve, 1200));
      if (viewer !== view) return;
      await loadDetail(view, { keepDraft: true });
      if (viewer === view && view.file?.retention_state === 'original') {
        view.restoreMessage = 'Файл восстановлен.';
        gallery.stale = true;
        drawViewer(view);
      }
    }
  } catch (error) {
    if (viewer === view && error.name !== 'AbortError') {
      view.restoreMessage = 'Не удалось обновить состояние. Откройте файл заново.';
      view.restoreFailed = true;
      drawViewer(view);
    }
  } finally {
    view.restorePolling = false;
  }
}

async function restoreMedia(view) {
  if (!view?.file || view.file.retention_state !== 'archived' || view.restoreSending) return;
  view.restoreSending = true;
  view.restoreMessage = '';
  view.restoreFailed = false;
  drawViewer(view);
  try {
    await request('/api/media/' + view.id + '/restore', { method: 'POST', signal: view.controller.signal });
    if (viewer !== view) return;
    view.file.restore_state = 'pending';
    view.file.restore_error = null;
    pollRestore(view);
  } catch (error) {
    if (viewer === view && error.name !== 'AbortError') {
      view.restoreMessage = error.status === 409 ? 'Архив уже недоступен.' : 'Не удалось запросить восстановление.';
      view.restoreFailed = true;
    }
  } finally {
    view.restoreSending = false;
    if (viewer === view) drawViewer(view);
  }
}

async function openViewer(id, focus) {
  viewer?.controller.abort();
  const view = { id, controller: new AbortController(), section: 'tags', file: null, draft: [], draftVersion: 0, busy: false };
  viewer = view;
  updateViewerPosition(view);
  find('[data-tag]').value = '';
  setFeedback('[data-review-feedback]', '');
  setFeedback('[data-tag-feedback]', '');
  find('[data-media]').replaceChildren(emptyMedia('Загружаем файл…'));
  drawViewer(view);
  if (focus) find('[data-back]').focus();
  try {
    await loadDetail(view);
    if (view.file?.restore_state === 'pending') pollRestore(view);
  } catch (error) {
    if (viewer === view && error.name !== 'AbortError') {
      const title = error.status === 404 ? 'Файл не найден' : 'Не удалось загрузить файл';
      find('[data-media]').replaceChildren(emptyMedia(title, 'Вернитесь в галерею.'));
    }
  }
}

function navigateFile(offset) {
  if (!viewer) return;
  const index = listPosition.indexOf(viewer.id);
  const id = index < 0 ? undefined : listPosition[index + offset];
  if (id !== undefined) navigate('viewer', id, { replace: true });
}

async function saveChange(operation, body) {
  const view = viewer;
  if (!view?.file || view.busy) return;
  const tags = operation === 'tags';
  const feedback = tags ? '[data-tag-feedback]' : '[data-review-feedback]';
  view.busy = true;
  setFeedback(feedback, '');
  drawViewer(view);
  try {
    const saved = await request('/api/media/' + view.id + '/' + operation, { method: 'PUT', body });
    gallery.stale = true;
    if (viewer === view) {
      updateDetail(view, saved, !tags);
      if (tags) setFeedback(feedback, 'Теги сохранены');
    } else if (page === 'gallery') {
      loadGallery();
    } else if (viewer?.id === view.id) {
      await loadDetail(viewer, { keepDraft: true });
    }
  } catch (error) {
    if (viewer !== view || error.name === 'AbortError') return;
    if (error.status === 409) {
      gallery.stale = true;
      try {
        await loadDetail(view, { keepDraft: !tags });
        if (viewer === view) setFeedback(feedback, 'Данные изменились в другой вкладке. Загружена актуальная версия.', true);
      } catch (refreshError) {
        if (viewer === view && refreshError.name !== 'AbortError') {
          setFeedback(feedback, 'Данные изменились. Откройте файл заново.', true);
        }
      }
    } else {
      setFeedback(feedback, tags ? 'Не удалось сохранить теги.' : 'Не удалось сохранить оценку.', true);
    }
  } finally {
    view.busy = false;
    if (viewer === view) drawViewer(view);
  }
}

function addTag() {
  if (!viewer?.file || viewer.busy) return;
  const input = find('[data-tag]');
  const value = input.value.trim();
  if (!value) return;
  if (viewer.draft.includes(value)) {
    setFeedback('[data-tag-feedback]', 'Этот тег уже есть.', true);
  } else if (viewer.draft.length >= 12) {
    setFeedback('[data-tag-feedback]', 'Можно добавить до 12 тегов.', true);
  } else {
    viewer.draft.push(value);
    input.value = '';
    setFeedback('[data-tag-feedback]', '');
    drawTags(viewer);
  }
  input.focus();
}

function scopeStatus(scope, pauses) {
  if (!scope.enabled) return ['Отключён', 'new'];
  if (pauses.has(scope.namespace)) return ['Пауза источника', 'waiting'];
  if (scope.lastError) return ['Повтор опроса', 'waiting'];
  return scope.lastSuccessAt ? ['Опрос по расписанию', 'yes'] : ['Ожидает опроса', 'new'];
}

const threadStates = {
  active: 'В очереди', paused: 'На паузе', canceling: 'Очищаем очередь',
  purging: 'Удаляем оригиналы', expired_pending: 'Тред закрыт, очищаем очередь',
};

function drawThreadQueue(threads) {
  const container = find('[data-thread-queue]');
  const open = new Set([...container.querySelectorAll('details[open]')].map(row => row.dataset.thread));
  container.replaceChildren(...threads.map(thread => {
    const key = [thread.namespace, thread.board, thread.thread_id].join('/');
    const row = el('details', undefined, 'cp-thread');
    row.dataset.thread = key;
    row.open = open.has(key);
    const summary = el('summary');
    summary.append(el('strong', thread.title || 'Тред #' + thread.thread_id),
      el('small', source(thread.namespace, thread.board) + ' · #' + thread.thread_id + ' · ' + threadStates[thread.state]));
    row.append(summary);
    const counts = el('p', 'Сообщений: ' + thread.posts + ' · Ожидает: ' + thread.waiting
      + ' · Скачивается: ' + thread.downloading + ' · Готово к сохранению: ' + thread.staged);
    row.append(counts);
    const board = encodeURIComponent(thread.board);
    const threadId = encodeURIComponent(thread.thread_id);
    const link = el('a', 'Открыть тред');
    link.href = thread.namespace === '4chan'
      ? 'https://boards.4chan.org/' + board + '/thread/' + threadId
      : 'https://2ch.org/' + board + '/res/' + threadId + '.html';
    link.target = '_blank';
    link.rel = 'noopener noreferrer';
    row.append(link);
    if (thread.state === 'active' || thread.state === 'paused') {
      const menu = el('select');
      menu.setAttribute('aria-label', 'Действие для треда #' + thread.thread_id);
      menu.append(new Option('Действие…', ''),
        thread.state === 'paused' ? new Option('Возобновить', 'resume') : new Option('Приостановить', 'pause'),
        new Option('Отменить загрузку', 'cancel'), new Option('Отменить и удалить оригиналы', 'purge'));
      menu.addEventListener('change', () => applyThreadAction(menu, key));
      row.append(menu);
    }
    return row;
  }));
  if (!threads.length) container.append(el('p', 'В очереди сейчас нет тредов.'));
}

async function applyThreadAction(menu, key) {
  const action = menu.value;
  if (!action) return;
  if (action === 'purge' && !window.confirm(
    'Удалить оригиналы и их записи для этого треда? Общие файлы останутся в других тредах. Архивы сохранятся.',
  )) {
    menu.value = '';
    return;
  }
  menu.disabled = true;
  menu.blur();
  try {
    await request('/api/threads/' + key.split('/').map(encodeURIComponent).join('/'), {
      method: 'POST', body: { action },
    });
    gallery.stale = true;
    setFeedback('[data-thread-feedback]', action === 'resume' ? 'Сбор возобновлён.' : 'Команда передана сборщику.');
    await loadStatus();
  } catch (error) {
    if (error.name !== 'AbortError') setFeedback('[data-thread-feedback]', 'Не удалось выполнить команду.', true);
  } finally {
    menu.disabled = false;
    menu.value = '';
  }
}

function formatReviews(review) {
  if (!review?.total) return 'Сохранённых медиа пока нет';
  return [['relevant', 'Актуальные'], ['irrelevant', 'Неактуальные'], ['unreviewed', 'Неотмеченные']]
    .map(([key, label]) => `${label} ${review[key].count} (${review[key].percent}%)`).join(' · ');
}

function formatQuota(used, limit, percent) {
  if (limit == null) return size(used) + ' · без указанного лимита';
  return size(used) + ' / ' + size(limit) + (percent == null ? '' : ' (' + percent + '%)');
}

function drawStatus(status) {
  const queue = status.queue || {};
  if (!find('[data-thread-queue]').contains(document.activeElement) || document.activeElement.tagName !== 'SELECT') {
    drawThreadQueue(status.threads || []);
  }
  const totals = [
    [queue.waiting || 0, 'В очереди'],
    [(queue.downloading || 0) + (queue.staged || 0), 'Скачивается'],
    [(queue.failed || 0) + (queue.unavailable || 0), 'Ошибки'],
  ];
  find('[data-totals]').replaceChildren(...totals.map(([value, label]) => {
    const item = el('span');
    item.append(el('b', value), label);
    return item;
  }));
  find('[data-review-totals]').textContent = formatReviews(status.review);
  const pauses = new Map((status.pauses || []).map(pause => [pause.namespace, pause]));
  const quotaReasons = {
    archive_quota_blocked: 'Архивы достигли лимита',
    protected_or_insufficient_media: 'Недостаточно файлов для архивации',
    archive_io_error: 'Ошибка архивации',
  };
  const quotas = status.retention || [];
  const quotaList = find('[data-storage-quotas]');
  quotaList.hidden = quotas.length === 0;
  quotaList.replaceChildren(...quotas.map(quota => detailRow(
    quota.source_id === '@manual' ? 'Ручные треды' : quota.source_id || 'Без источника',
    [
      'Оригиналы (' + quota.original_count + ') ' + formatQuota(quota.original_bytes, quota.originals_limit, quota.original_percent),
      'Архивы (' + quota.archive_count + ' медиа) ' + formatQuota(quota.archive_bytes, quota.archive_limit, quota.archive_percent),
      quota.marked_bytes ? 'К удалению ' + size(quota.marked_bytes) : '',
      quota.paused_reason ? 'Сбор приостановлен. ' + (quotaReasons[quota.paused_reason] || '') : '',
    ].filter(Boolean).join(' · '),
    formatReviews(quota.review),
  )));
  const scopes = status.scopes || [];
  updateBoards(scopes.map(scope => ({
    board: booruTypes.has(scope.sourceType) ? null : scope.scopeKey,
    source_type: scope.sourceType, source_id: scope.sourceId,
  })));
  const scopeList = find('[data-scopes]');
  scopeList.hidden = scopes.length === 0;
  scopeList.replaceChildren(...scopes.map(scope => {
    const row = el('div', undefined, 'cp-source-row');
    const lastScan = date(scope.lastSuccessAt);
    const details = [scope.startAt == null ? '' : 'С ' + new Date(scope.startAt).toISOString().slice(0, 10),
      lastScan ? 'Последний опрос · ' + lastScan : '', scope.lastError].filter(Boolean);
    const [label, state] = scopeStatus(scope, pauses);
    const badge = el('span', label, 'cp-status');
    badge.dataset.state = state;
    const board = booruTypes.has(scope.sourceType) ? null : scope.scopeKey;
    row.append(detailRow(source(scope.sourceType || scope.sourceId, board, scope.sourceId), details.join(' · ')), badge);
    return row;
  }));
  find('[data-queue-errors]').replaceChildren(...(status.errors || []).map(error => {
    const row = el('div', undefined, 'cp-queue-error');
    const title = error.state === 'unavailable' ? 'Файл недоступен'
      : error.state === 'failed' ? 'Ошибка скачивания' : 'Повтор скачивания';
    const details = ['Задание ' + error.id, error.sourceId, error.error].filter(Boolean).join(' · ');
    row.append(icon('!'), detailRow(title, details));
    return row;
  }));
  setFeedback('[data-status-feedback]', scopes.length ? '' : 'Источники пока не опрашивались.');
}

async function loadStatus() {
  if (statusRequest) return;
  const refresh = find('[data-refresh-status]');
  refresh.disabled = true;
  setFeedback('[data-status-feedback]', 'Загружаем состояние…');
  statusRequest = request('/api/status');
  try {
    drawStatus(await statusRequest);
  } catch (error) {
    if (error.name !== 'AbortError') setFeedback('[data-status-feedback]', 'Не удалось загрузить состояние.', true);
  } finally {
    statusRequest = null;
    refresh.disabled = false;
  }
}

async function loadArchives({ append = false } = {}) {
  if (archiveRequest) return;
  const more = find('[data-more-archives]');
  const list = find('[data-archives]');
  more.disabled = true;
  setFeedback('[data-archives-feedback]', 'Загружаем архивы…');
  archiveRequest = request('/api/archives' + (append ? '?before=' + nextArchive : ''));
  try {
    const result = await archiveRequest;
    const rows = result.items.map(archive => {
      const source = archive.source_id === '@manual' ? 'Ручные треды' : archive.source_id;
      const state = archive.removed_at ? 'Удалён ' + date(archive.removed_at) : 'В хранилище';
      const label = archive.legacy ? ' · Состав по сохранившимся связям в БД' : '';
      return detailRow('Архив №' + archive.archive_id,
        [source, date(archive.created_at), size(archive.size), state].join(' · ') + label, formatReviews(archive.review));
    });
    if (append) list.append(...rows);
    else list.replaceChildren(...rows);
    nextArchive = result.next_before;
    more.hidden = nextArchive === null;
    setFeedback('[data-archives-feedback]', list.children.length ? '' : 'Сохранённых записей об архивах пока нет.');
  } catch (error) {
    if (error.name !== 'AbortError') setFeedback('[data-archives-feedback]', 'Не удалось загрузить архивы.', true);
  } finally {
    archiveRequest = null;
    more.disabled = false;
  }
}

async function logout(button) {
  button.disabled = true;
  try {
    await request('/logout', { method: 'POST' });
    window.location.replace('/login');
  } catch (error) {
    if (error.name !== 'AbortError') {
      setFeedback('[data-logout-feedback]', 'Не удалось завершить сессию. Попробуйте ещё раз.', true);
    }
  } finally {
    button.disabled = false;
  }
}

function route({ focus = false } = {}) {
  const path = window.location.hash.slice(1);
  const match = /^media\/([1-9][0-9]*)$/.exec(path);
  const id = match && Number(match[1]);
  const nextPage = Number.isSafeInteger(id) ? 'viewer' : ['sources', 'access'].includes(path) ? path : 'gallery';
  if (nextPage === page && (nextPage !== 'viewer' || id === viewer?.id)) return;

  const fromViewer = page === 'viewer';
  for (const screen of findAll('[data-screen]')) screen.hidden = screen.dataset.screen !== nextPage;
  for (const button of findAll('.cp-header [data-page]:not(.cp-wordmark)')) {
    if (button.dataset.page === (nextPage === 'viewer' ? 'gallery' : nextPage)) {
      button.setAttribute('aria-current', 'page');
    } else {
      button.removeAttribute('aria-current');
    }
  }
  page = nextPage;

  if (page === 'viewer') {
    if (!fromViewer && !listPosition.includes(id)) listPosition = gallery.items.map(file => file.id);
    openViewer(id, focus && !fromViewer);
    return;
  }
  const lastFile = viewer?.id;
  viewer?.controller.abort();
  viewer = null;
  find('[data-media]').replaceChildren();
  if (page === 'gallery') {
    if (gallery.stale) {
      galleryFocus = fromViewer ? lastFile : null;
      loadGallery();
    } else if (fromViewer) {
      focusGalleryItem(lastFile);
    }
  }
  if (page === 'sources') loadStatus();
}

function navigate(pageName, id, { replace = false } = {}) {
  const fragment = pageName === 'gallery' ? '' : pageName === 'viewer' ? '#media/' + id : '#' + pageName;
  if (window.location.hash !== fragment) {
    const url = window.location.pathname + window.location.search + fragment;
    if (replace) window.history.replaceState(null, '', url);
    else window.history.pushState(null, '', url);
  }
  route({ focus: true });
}

document.addEventListener('click', event => {
  const button = event.target.closest('button');
  if (!button || button.disabled) return;
  if (button.matches('[data-open]')) {
    listPosition = gallery.items.map(item => item.id);
    navigate('viewer', Number(button.dataset.open));
  } else if (button.matches('[data-page]')) {
    navigate(button.dataset.page);
  } else if (button.matches('[data-filter]')) {
    gallery.review = button.dataset.filter;
    for (const item of findAll('[data-filter]')) item.setAttribute('aria-pressed', String(item === button));
    loadGallery();
  } else if (button.matches('[data-more]')) {
    loadGallery(true);
  } else if (button.matches('[data-retry-gallery]')) {
    loadGallery();
  } else if (button.matches('[data-select-loaded]')) {
    for (const file of gallery.items) {
      if (selected.size === selectionLimit) break;
      selected.set(file.id, file.size);
    }
    drawGallery();
  } else if (button.matches('[data-clear-selection]')) {
    selected.clear();
    drawGallery();
  } else if (button.matches('[data-batch]')) {
    applyBatch(button.dataset.batch);
  } else if (button.matches('[data-tile-size]')) {
    setTileScale(tileScale + Number(button.dataset.tileSize));
  } else if (button.matches('[data-restore]')) {
    restoreMedia(viewer);
  } else if (button.matches('[data-rate]') && viewer?.file) {
    if (button.dataset.rate !== rating(viewer.file)) {
      saveChange('review', {
        is_relevant: button.dataset.rate === 'yes', version: viewer.file.review_version || 0,
      });
    }
  } else if (button.matches('[data-section]') && viewer) {
    viewer.section = button.dataset.section;
    drawSection(viewer);
    if (viewer.section === 'history') loadDetail(viewer, { keepDraft: true }).catch(() => {});
  } else if (button.matches('[data-prev], [data-next]')) {
    navigateFile(button.matches('[data-next]') ? 1 : -1);
  } else if (button.matches('[data-remove-tag]') && viewer) {
    viewer.draft = viewer.draft.filter(tag => tag !== button.dataset.removeTag);
    setFeedback('[data-tag-feedback]', '');
    drawTags(viewer);
    find('[data-tag]').focus();
  } else if (button.matches('[data-save-tags]') && viewer?.file) {
    saveChange('tags', { tags: [...viewer.draft], version: viewer.draftVersion });
  } else if (button.matches('[data-logout]')) {
    logout(button);
  } else if (button.matches('[data-refresh-status]')) {
    loadStatus();
    if (find('[data-archive-panel]').open) loadArchives();
  } else if (button.matches('[data-more-archives]') && nextArchive != null) {
    loadArchives({ append: true });
  }
});

find('[data-archive-panel]').addEventListener('toggle', event => {
  if (event.target.open) loadArchives();
});

find('[data-search]').addEventListener('input', () => {
  clearTimeout(searchTimer);
  searchTimer = setTimeout(() => { loadGallery(); }, 220);
});
for (const filter of findAll('[data-board], [data-kind], [data-storage]')) {
  filter.addEventListener('change', () => { clearTimeout(searchTimer); loadGallery(); });
}
find('[data-tag-form]').addEventListener('submit', event => {
  event.preventDefault();
  addTag();
});
setTileScale(tileScale);
document.addEventListener('keydown', event => {
  if (page !== 'viewer' || event.target.closest('input, select, textarea, video') || event.ctrlKey || event.metaKey) return;
  if (event.key === 'ArrowRight' || event.key === 'ArrowLeft') {
    event.preventDefault();
    navigateFile(event.key === 'ArrowRight' ? 1 : -1);
  } else if (event.key === 'Escape') {
    event.preventDefault();
    navigate('gallery');
  }
});
window.addEventListener('popstate', () => route({ focus: true }));
window.addEventListener('hashchange', () => route({ focus: true }));

route();
if (page !== 'sources') loadStatus();
setInterval(() => { if (page === 'sources' && !document.hidden) loadStatus(); }, 8000);
