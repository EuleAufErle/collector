'use strict';

const find = selector => document.querySelector(selector);
const csrf = find('meta[name="csrf-token"]').content;
const form = find('[data-filters]');
const autoplay = form.elements.autoplay;
const card = find('[data-card]');
const yes = find('[data-rate="yes"]');
const no = find('[data-rate="no"]');
const undo = find('[data-undo]');
const retry = find('[data-retry]');
const feedback = find('[data-feedback]');
const gesture = find('[data-gesture]');
const history = [];
const dates = new Intl.DateTimeFormat('ru', { day: 'numeric', month: 'short', year: 'numeric' });
let items = [], current, nextCursor, loaded, busy = false, preloaded, pointer, onRetry;
let deferredInstall;
try {
  autoplay.checked = localStorage.getItem('collector:mobile:autoplay') === 'true';
} catch { /* The setting still works for this page. */ }

class RequestError extends Error {
  constructor(status) {
    super(String(status));
    this.status = status;
  }
}

async function request(path, options = {}) {
  const headers = { Accept: 'application/json' };
  if (options.method) headers['X-CSRF-Token'] = csrf;
  if (options.body) headers['Content-Type'] = 'application/json';
  const response = await fetch(path, {
    ...options, headers, cache: 'no-store', signal: AbortSignal.timeout(12000),
    body: options.body ? JSON.stringify(options.body) : undefined,
  });
  if (response.status === 401 || (response.status === 403 && options.method)) {
    window.location.replace('/mobile/login');
    throw new DOMException('Session ended', 'AbortError');
  }
  if (!response.ok) throw new RequestError(response.status);
  return response.status === 204 ? null : response.json();
}

function setFeedback(message = '', callback) {
  feedback.textContent = message;
  feedback.dataset.error = String(Boolean(callback));
  onRetry = callback;
  retry.hidden = !callback;
}

function controls() {
  yes.disabled = no.disabled = busy || !current || Boolean(onRetry);
  undo.disabled = busy || !history.length || Boolean(onRetry && current);
  retry.disabled = busy;
  for (const control of form.elements) control.disabled = busy;
}

async function action(task) {
  if (busy) return;
  busy = true;
  setFeedback();
  controls();
  try {
    await task();
  } finally {
    busy = false;
    controls();
  }
}

function mediaPath(item, part) {
  return '/media/' + item.id + '/' + part;
}

function isVideo(item) {
  return item.media_type.startsWith('video/');
}

function prepare(item) {
  const image = new Image();
  image.decoding = 'async';
  image.draggable = false;
  image.alt = isVideo(item) ? '' : item.name;
  image.src = mediaPath(item, isVideo(item) ? 'preview' : 'content');
  return image;
}

function message(text) {
  const paragraph = document.createElement('p');
  paragraph.textContent = text;
  card.replaceChildren(paragraph);
}

function play(item, automatic = false) {
  const video = document.createElement('video');
  video.controls = true;
  video.playsInline = true;
  video.muted = automatic;
  video.preload = 'none';
  video.poster = mediaPath(item, 'preview');
  video.src = mediaPath(item, 'content');
  video.setAttribute('aria-label', item.name);
  video.addEventListener('error', () => {
    if (video.isConnected) message('Не удалось воспроизвести видео.');
  });
  const gestures = document.createElement('div');
  gestures.className = 'video-gestures';
  gestures.setAttribute('aria-hidden', 'true');
  card.replaceChildren(video, gestures);
  video.play().catch(error => {
    if (automatic && video.isConnected && error.name === 'NotAllowedError') showPoster(item);
  });
}

function showPoster(item) {
  const video = isVideo(item);
  const image = preloaded?.id === item.id ? preloaded.image : prepare(item);
  card.replaceChildren(image);
  function imageUnavailable() {
    if (current?.id !== item.id || !image.isConnected) return;
    if (video) image.hidden = true;
    else message('Не удалось открыть изображение.');
  }
  image.addEventListener('error', imageUnavailable, { once: true });
  if (image.complete && !image.naturalWidth) imageUnavailable();
  if (video) {
    const button = document.createElement('button');
    button.type = 'button';
    button.className = 'play';
    button.textContent = '▶ Воспроизвести';
    function activate() {
      if (button.isConnected && current?.id === item.id) play(item);
    }
    button.addEventListener('click', activate);
    button.addEventListener('pointerup', event => {
      if (event.isPrimary && event.pointerType === 'touch'
          && button.contains(document.elementFromPoint(event.clientX, event.clientY))) activate();
    });
    card.append(button);
  }
}

function render() {
  pointer = null;
  clearGesture();
  card.querySelector('video')?.pause();
  find('[data-meta]').textContent = '';
  if (!current) {
    message(loaded && nextCursor === null ? 'Медиа для разметки закончились.' : 'Загружаем медиа…');
    return;
  }
  const item = current;
  if (isVideo(item) && autoplay.checked) play(item, true);
  else showPoster(item);
  const source = [item.source_type, item.board ? '/' + item.board + '/' : item.source_id].filter(Boolean).join(' ');
  const label = item.is_relevant === null ? 'Без оценки' : item.is_relevant ? 'Актуально' : 'Неактуально';
  const thread = item.thread_title || (item.thread ? 'Тред №' + item.thread : '');
  const artists = item.artist_tags?.length ? 'Авторы ' + item.artist_tags.join(', ') : '';
  find('[data-meta]').textContent = [source, thread, artists, dates.format(item.first_saved_at), label].filter(Boolean).join(' · ');
  preloaded = items[0] ? { id: items[0].id, image: prepare(items[0]) } : null;
}

async function advance() {
  card.querySelector('video')?.pause();
  if (!items.length && (!loaded || nextCursor !== null)) {
    const query = new URLSearchParams({ kind: 'visual', order: form.elements.order.value, limit: '24' });
    const source = form.elements.source.value;
    if (source) {
      const [type, board, sourceId] = JSON.parse(source);
      query.set('source_type', type);
      if (board) query.set('board', board);
      if (sourceId) query.set('source_id', sourceId);
    }
    if (!form.elements.rated.checked) query.set('review', 'new');
    if (nextCursor) query.set('cursor', nextCursor);
    try {
      const result = await request('/api/media?' + query);
      items = result.items;
      nextCursor = result.next_cursor;
      loaded = true;
    } catch (error) {
      if (error.name !== 'AbortError') {
        message('Медиа пока недоступны.');
        find('[data-meta]').textContent = '';
        retry.textContent = 'Повторить';
        setFeedback('Проверьте соединение с сервером.', () => action(advance));
      }
      return;
    }
  }
  current = items.shift() || null;
  render();
  if (!current) {
    retry.textContent = 'Проверить новые медиа';
    setFeedback('', () => action(reset));
  }
}

async function reset() {
  items = [];
  current = preloaded = nextCursor = null;
  loaded = false;
  history.length = 0;
  retry.textContent = 'Повторить';
  render();
  await advance();
}

async function writeVote(item, version, value, after, resending = false) {
  const url = '/api/media/' + item.id;
  let updated;
  try {
    updated = await request(url + '/review', { method: 'PUT', body: { version, is_relevant: value } });
  } catch (error) {
    if (error.name === 'AbortError') return;
    if (error.status === 409) {
      try {
        const fresh = await request(url);
        if (resending && fresh.review_version === version + 1 && fresh.is_relevant === value) {
          await after(fresh);
          return;
        }
        if (current?.id === fresh.id) {
          current = fresh;
          render();
        }
        const index = history.findIndex(entry => entry.item.id === fresh.id);
        if (index >= 0) history.splice(index, 1);
        setFeedback('Оценка уже изменилась. Проверьте текущую карточку.');
      } catch (refreshError) {
        if (refreshError.name !== 'AbortError') setFeedback('Не удалось проверить текущую оценку.', () => action(reset));
      }
      return;
    }
    if (error.status === 404) {
      history.splice(0, history.length, ...history.filter(entry => entry.item.id !== item.id));
      if (current?.id === item.id) await advance();
      setFeedback('Файл больше недоступен.');
      return;
    }
    retry.textContent = 'Повторить';
    setFeedback('Оценка не подтверждена сервером.', () => action(() => writeVote(item, version, value, after, true)));
    return;
  }
  await after(updated);
}

function rate(value) {
  if (!current || busy || onRetry) return;
  const item = current;
  action(() => writeVote(item, item.review_version, value, async updated => {
    if (updated.review_version !== item.review_version) {
      history.push({ item, version: updated.review_version });
      if (history.length > 32) history.shift();
    }
    current = null;
    await advance();
  }));
}

function undoVote() {
  const last = history.at(-1);
  if (!last || busy || (onRetry && current)) return;
  action(() => writeVote(last.item, last.version, last.item.is_relevant, async updated => {
    history.pop();
    if (current) items.unshift(current);
    items = items.filter(item => item.id !== updated.id);
    current = updated;
    render();
    setFeedback('Последняя оценка отменена.');
  }));
}

function direction(x, y) {
  if (Math.abs(x) > 52 && Math.abs(x) > Math.abs(y) * 1.2) return x > 0 ? 'yes' : 'no';
  if (y > 56 && y > Math.abs(x) * 1.2 && history.length) return 'undo';
  return '';
}

function clearGesture() {
  card.style.transform = '';
  gesture.hidden = true;
}

card.addEventListener('pointerdown', event => {
  if ((!current && !history.length) || busy || (onRetry && current) || !event.isPrimary
      || event.button !== 0 || event.target.closest('button, video')) return;
  pointer = { id: event.pointerId, x: event.clientX, y: event.clientY };
  card.setPointerCapture(event.pointerId);
});
card.addEventListener('pointermove', event => {
  if (pointer?.id !== event.pointerId) return;
  const x = event.clientX - pointer.x, y = event.clientY - pointer.y;
  card.style.transform = 'translateX(' + Math.max(-100, Math.min(100, x / 2)) + 'px)';
  const choice = direction(x, y);
  gesture.hidden = !choice;
  gesture.dataset.direction = choice;
  gesture.textContent = { yes: 'Актуально', no: 'Неактуально', undo: 'Отменить последнее' }[choice] || '';
});
card.addEventListener('pointerup', event => {
  if (pointer?.id !== event.pointerId) return;
  const choice = direction(event.clientX - pointer.x, event.clientY - pointer.y);
  pointer = null;
  clearGesture();
  if (choice === 'undo') undoVote();
  else if (choice) rate(choice === 'yes');
});
card.addEventListener('lostpointercapture', () => { pointer = null; clearGesture(); });

yes.addEventListener('click', () => rate(true));
no.addEventListener('click', () => rate(false));
undo.addEventListener('click', undoVote);
retry.addEventListener('click', () => onRetry?.());
form.addEventListener('change', event => {
  if (event.target !== autoplay) {
    action(reset);
    return;
  }
  try {
    localStorage.setItem('collector:mobile:autoplay', String(autoplay.checked));
  } catch { /* The setting still works for this page. */ }
  if (current && isVideo(current)) render();
});
form.addEventListener('submit', event => event.preventDefault());
find('[data-logout]').addEventListener('click', async () => {
  try {
    await request('/logout', { method: 'POST' });
    window.location.replace('/mobile/login');
  } catch (error) {
    if (error.name !== 'AbortError') setFeedback('Не удалось выйти. Проверьте соединение.');
  }
});
const install = find('[data-install]');
window.addEventListener('beforeinstallprompt', event => {
  event.preventDefault();
  deferredInstall = event;
  install.hidden = false;
});
install.addEventListener('click', () => {
  deferredInstall?.prompt().catch(() => {});
  deferredInstall = null;
  install.hidden = true;
});
request('/api/media/sources').then(sources => {
  for (const item of sources) {
    form.elements.source.add(new Option(
      [item.source_type, item.board ? '/' + item.board + '/' : item.source_id].filter(Boolean).join(' · '),
      JSON.stringify([item.source_type, item.board, item.source_id]),
    ));
  }
}).catch(() => {});
action(reset);
