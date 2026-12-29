// 디퍼드 확장
// 하는 일: 켜기/끄기, 전송 직전에 접수, 접수 id 저장, 끊긴 뒤 폴링, 못 받은 답변과 지난 답변 가져오기.
// 구글 키와 프록시 비밀번호는 다루지 않는다. 모든 요청은 실리태번 서버를 거치고, 비밀번호는 서버가 붙인다.

import {
    chat,
    chat_metadata,
    cleanUpMessage,
    event_types,
    eventSource,
    getRequestHeaders,
    is_send_press,
    name2,
    saveChatConditional,
    saveReply,
    saveSettingsDebounced,
} from '../../../../script.js';
import { extension_settings, getContext } from '../../../extensions.js';
import { selected_group } from '../../../group-chats.js';
import { oai_settings } from '../../../openai.js';
import { callGenericPopup, POPUP_TYPE } from '../../../popup.js';

const TITLE = '디퍼드';
const JOBS_FILE = 'st-deferred-jobs.json';
const KEEP_MS = 7 * 24 * 60 * 60 * 1000; // 구글도 7일 뒤에 답변을 지운다
const POLL_MS = 30_000;
const POLL_MAX = 40;
const TYPES = { normal: '전송', regenerate: '재생성', swipe: '스와이프' };
const STATES = { waiting: '기다리는 중', received: '받음', failed: '실패', cancelled: '취소함' };

const settings = extension_settings.deferred ??= { enabled: false, workerUrl: '' };

// 자동 폴링은 요청을 보낸 기기에서만 한다. 두 기기가 같은 답변을 동시에 넣는 것을 막는다.
const device = localStorage.getItem('deferred_device') || crypto.getRandomValues(new Uint32Array(2)).join('-');
localStorage.setItem('deferred_device', device);

// ───────── 접수 id 목록 (실리태번 서버의 파일) ─────────

async function readJobs() {
    const res = await fetch(`/user/files/${JOBS_FILE}?t=${Date.now()}`, { cache: 'no-store' });
    if (res.status === 404) return [];
    if (!res.ok) throw new Error(`접수 목록을 읽지 못했어요 (${res.status})`);
    const jobs = await res.json();
    return jobs.filter(job => Date.now() - job.sentAt < KEEP_MS);
}

let queue = Promise.resolve();

/** 항상 파일을 새로 읽어서 고친 뒤 저장한다. 다른 기기가 쓴 내용을 덮어쓰지 않기 위해서다. */
function changeJobs(change) {
    const run = queue.then(async () => {
        const jobs = change(await readJobs());
        const bytes = new TextEncoder().encode(JSON.stringify(jobs));
        let binary = '';
        for (const byte of bytes) binary += String.fromCharCode(byte);
        const res = await fetch('/api/files/upload', {
            method: 'POST',
            headers: getRequestHeaders(),
            body: JSON.stringify({ name: JOBS_FILE, data: btoa(binary) }),
        });
        if (!res.ok) throw new Error(`접수 목록을 저장하지 못했어요 (${res.status})`);
        showStatus(jobs);
    });
    queue = run.catch(() => { });
    return run;
}

function updateJob(id, values) {
    return changeJobs(jobs => jobs.map(job => job.id === id ? { ...job, ...values } : job))
        .catch(error => console.error('[deferred]', error));
}

// ───────── 클플 호출 ─────────

/** 실리태번의 "추가 헤더" 설정(YAML)에 헤더를 더한다. */
function addHeaders(yaml, headers) {
    const text = String(yaml || '').trim();
    const entries = Object.entries(headers).map(([key, value]) => `${JSON.stringify(key)}: ${JSON.stringify(value)}`);
    if (text.startsWith('{')) {
        const inner = text.slice(1, text.lastIndexOf('}')).trim().replace(/,$/, '');
        return `{${[inner, ...entries].filter(Boolean).join(', ')}}`;
    }
    if (text.startsWith('-')) return [text, ...entries.map(entry => `- ${entry}`)].join('\n');
    return [text, ...entries].filter(Boolean).join('\n');
}

const sameUrl = (a, b) => Boolean(a) && String(a).replace(/\/+$/, '') === String(b).replace(/\/+$/, '');
const isWorkerSelected = () => oai_settings.chat_completion_source === 'custom' && sameUrl(settings.workerUrl, oai_settings.custom_url);

async function callWorker(action, id, data) {
    const base = data ?? {
        chat_completion_source: 'custom',
        custom_url: oai_settings.custom_url,
        custom_include_headers: oai_settings.custom_include_headers,
        model: 'deferred',
        messages: [{ role: 'user', content: '-' }],
    };
    const headers = { 'x-deferred-action': action, ...(id ? { 'x-deferred-id': id } : {}) };
    const res = await fetch('/api/backends/chat-completions/generate', {
        method: 'POST',
        headers: getRequestHeaders(),
        body: JSON.stringify({ ...base, stream: false, custom_include_headers: addHeaders(base.custom_include_headers, headers) }),
    });
    const json = await res.json().catch(() => null);
    if (json?.deferred) return json.deferred;
    throw new Error(json?.error?.message || `클플 응답을 읽지 못했어요 (${res.status})`);
}

// ───────── 전송 ─────────

/** 지금 진행 중인 생성. 중지 버튼을 눌렀는지, 답변을 받았는지 알기 위해 둔다. */
let active = null;
/** 취소하는 중인 접수 id */
let cancelling = null;

const isPlaceholder = text => ['', '...'].includes(String(text ?? '').trim());
const lastUserIndex = () => chat.findLastIndex(message => message.is_user);
const chatKey = () => chat_metadata?.integrity || getContext().chatId || '';

/** 실리태번이 보내기 직전에 부른다. 이 함수가 끝날 때까지 실리태번은 기다린다. */
async function onBeforeSend(data) {
    if (!settings.enabled || data.chat_completion_source !== 'custom' || !sameUrl(settings.workerUrl, data.custom_url)) return;
    const type = data.type || 'normal';
    if (!Object.hasOwn(TYPES, type)) return;
    if (selected_group) {
        toastr.info('그룹 채팅은 아직 지원하지 않아 일반 요금으로 보내요.', TITLE);
        return;
    }

    stopPolling();
    const generation = active;
    const job = {
        chat: chatKey(),
        name: name2,
        type,
        anchor: lastUserIndex(),
        sentAt: Date.now(),
        state: 'waiting',
        device,
    };

    let id = 'none'; // 접수에 실패하면 클플이 원래 요청도 거절한다. 일반 요금으로 나가지 않게 하기 위해서다.
    try {
        const result = await callWorker('submit', null, data);
        if (!result.id) throw new Error(result.error);
        id = job.id = result.id;
    } catch (error) {
        toastr.error(error.message, `${TITLE} 접수 실패`, { timeOut: 15000 });
    }

    if (job.id) {
        job.stopped = Boolean(generation?.stopped);
        if (generation) generation.id = job.id;
        await changeJobs(jobs => [job, ...jobs]).catch(error => {
            console.error('[deferred]', job.id, error);
            toastr.warning('접수는 됐지만 id 를 저장하지 못했어요. 지금 끊기면 답변을 받을 수 없어요.', TITLE);
        });
        if (job.stopped) await cancelJob(job.id); // 접수하는 사이에 중지를 누른 경우
    }
    data.custom_include_headers = addHeaders(data.custom_include_headers, { 'x-deferred-id': id });
}

function onStarted(type, _params, dryRun) {
    if (dryRun || type === 'quiet') return;
    active = { id: null, stopped: false };
    render();
}

/** 구글의 생성을 취소한다. 취소하지 못하면 나중에 버튼으로 받을 수 있게 남겨둔다. */
async function cancelJob(id) {
    cancelling = id;
    try {
        const result = await callWorker('cancel', id);
        if (!result.cancelled) throw new Error(result.error);
        await updateJob(id, { state: 'cancelled' });
        toastr.info('구글에서도 생성을 취소했어요.', TITLE);
    } catch (error) {
        toastr.warning(`${error.message} 답변은 전송 버튼 옆 아이콘으로 받을 수 있어요.`, `${TITLE} 취소 실패`, { timeOut: 15000 });
    } finally {
        cancelling = null;
        render();
    }
}

/** 사용자가 직접 멈췄을 때만 불린다. 연결이 끊긴 경우에는 불리지 않으므로 취소되지 않는다. */
function onStopped() {
    if (!active || active.stopped) return;
    active.stopped = true;
    if (!active.id) return; // 아직 접수 중이면 접수가 끝난 뒤 취소한다
    cancelJob(active.id);
    updateJob(active.id, { stopped: true });
}

function onReceived(messageId, type) {
    if (!active?.id || !Object.hasOwn(TYPES, type || 'normal') || isPlaceholder(chat[messageId]?.mes)) return;
    updateJob(active.id, { state: 'received' });
    active = null;
}

/** 생성이 끝났는데 답변을 못 받았으면 폴링을 시작한다. */
function onEnded() {
    const generation = active;
    if (!generation) return;
    setTimeout(() => {
        render();
        if (active !== generation || !generation.id || generation.stopped || is_send_press) return;
        active = null;
        toastr.info('연결이 끊겼어요. 답변이 완성되면 자동으로 가져올게요.', TITLE);
        startPolling(generation.id, POLL_MS);
    }, 2000);
}

// ───────── 답변 가져오기 ─────────

/** 받은 답변을 열려 있는 채팅에 넣는다. */
async function insertReply(job, result, manual) {
    const text = cleanUpMessage({ getMessage: result.content, isImpersonate: false, isContinue: false });
    if (chat.some(message => !message.is_user && (message.mes === text || message.swipes?.includes(text)))) {
        await updateJob(job.id, { state: 'received' });
        toastr.info('이미 채팅에 있는 답변이에요.', TITLE);
        return;
    }
    if (lastUserIndex() !== job.anchor) {
        if (!manual) {
            toastr.info('답변이 완성됐지만 그 뒤로 채팅이 진행돼서 넣지 않았어요. 전송 버튼 옆 아이콘으로 받을 수 있어요.', TITLE);
            return;
        }
        const ok = await callGenericPopup('이 요청을 보낸 뒤로 채팅이 바뀌었어요. 그래도 맨 아래에 넣을까요?', POPUP_TYPE.CONFIRM);
        if (!ok) return;
    }
    if (chatKey() !== job.chat || is_send_press) return;

    const last = chat[chat.length - 1];
    let type = 'normal';
    if (last && !last.is_user && !last.is_system) {
        // 마지막이 캐릭터 메시지면 스와이프로 넣는다. 끊겨서 남은 빈 메시지면 그 자리를 채운다.
        type = 'swipe';
        if (!Array.isArray(last.swipes) || last.swipe_id === undefined) {
            last.swipes = [last.mes];
            last.swipe_info = [{ send_date: last.send_date, extra: structuredClone(last.extra ?? {}) }];
            last.swipe_id = 0;
        }
        if (isPlaceholder(last.mes) && last.swipe_id >= last.swipes.length - 1) {
            last.swipes.length = last.swipe_id;
            if (Array.isArray(last.swipe_info)) last.swipe_info.length = Math.min(last.swipe_info.length, last.swipe_id);
        } else {
            last.extra = {};
        }
        last.swipe_id = last.swipes.length; // 새 칸은 saveReply 가 만든다
    }
    await saveReply({ type, getMessage: text, reasoning: result.reasoning || '' });
    await saveChatConditional();
    getContext().swipe?.refresh?.(true);
    await updateJob(job.id, { state: 'received' });
    toastr.success('답변을 가져왔어요.', TITLE);
}

/** @returns {Promise<boolean>} 더 확인할 필요가 없으면 true */
async function checkJob(job, manual) {
    const result = await callWorker('status', job.id);
    if (result.state === 'waiting') {
        if (manual) toastr.info(result.note ? `아직 확인하지 못했어요. ${result.note}` : '아직 생성 중이에요.', TITLE);
        return false;
    }
    if (result.state === 'failed') {
        await updateJob(job.id, { state: 'failed' });
        toastr.error(result.error, TITLE, { timeOut: 15000 });
        return true;
    }
    if (chatKey() !== job.chat || is_send_press) return true;
    await insertReply(job, result, manual);
    return true;
}

// ───────── 폴링 ─────────

let poll = null;

function stopPolling() {
    clearTimeout(poll?.timer);
    poll = null;
}

/** 가장 최근 요청 하나만, 그 채팅이 열려 있는 동안 최대 40회 확인한다. */
function startPolling(id, delay) {
    stopPolling();
    const mine = poll = { count: 0, timer: 0, busy: false, tick: null };
    mine.tick = async () => {
        if (poll !== mine || mine.busy) return;
        clearTimeout(mine.timer);
        mine.busy = true;
        let finished = false;
        try {
            const job = (await readJobs())[0];
            if (job?.id !== id || job.state !== 'waiting' || job.chat !== chatKey() || is_send_press) {
                finished = true;
            } else if (isWorkerSelected()) {
                finished = await checkJob(job, false);
            }
        } catch (error) {
            console.warn('[deferred]', error);
        }
        mine.busy = false;
        if (poll !== mine) return;
        if (finished) return stopPolling();
        if (++mine.count >= POLL_MAX) {
            stopPolling();
            toastr.info('아직 답변이 없어서 자동 확인을 멈췄어요. 나중에 전송 버튼 옆 아이콘을 눌러주세요.', TITLE);
            return;
        }
        mine.timer = setTimeout(mine.tick, POLL_MS);
    };
    mine.timer = setTimeout(mine.tick, delay);
}

async function onChatChanged() {
    stopPolling();
    active = null;
    try {
        const jobs = await readJobs();
        showStatus(jobs);
        const job = jobs[0];
        if (job?.state === 'waiting' && !job.stopped && job.device === device && job.chat === chatKey()) startPolling(job.id, 1000);
    } catch (error) {
        console.warn('[deferred]', error);
    }
}

// ───────── 화면 ─────────

/** 마지막으로 읽은 접수 목록 */
let knownJobs = [];

const jobsHere = () => knownJobs.filter(job => job.chat === chatKey() && job.state !== 'cancelled');
const unreceivedHere = () => jobsHere().filter(job => job.state === 'waiting' && job.id !== cancelling);

function showStatus(jobs) {
    knownJobs = jobs;
    render();
}

function describeJob(job) {
    const time = new Date(job.sentAt).toLocaleString('ko-KR', { month: 'numeric', day: 'numeric', hour: '2-digit', minute: '2-digit' });
    return `${time} ${TYPES[job.type]}, ${STATES[job.state]}`;
}

function render() {
    // 켜짐 표시: 요술봉 메뉴, 확장 탭
    $('#deferred_toggle span').text(`디퍼드: ${settings.enabled ? '활성' : '비활성'}`);
    $('#deferred_enabled').prop('checked', settings.enabled);

    // 못 받은 답변 아이콘: 정상적으로 기다리는 중에는 띄우지 않는다
    $('#deferred_fetch').toggleClass('deferred_show', !is_send_press && unreceivedHere().length > 0);

    // 확장 탭의 지난 답변 목록
    const rows = jobsHere().map(job => {
        const row = $('<div class="deferred_row">').append($('<span>').text(describeJob(job)));
        if (job.state !== 'failed') {
            row.append($('<div class="menu_button interactable" tabindex="0">가져오기</div>').on('click', () => fetchJob(() => job)));
        }
        return row;
    });
    $('#deferred_history').empty().append(rows.length ? rows : $('<small>이 채팅에는 아직 없어요.</small>'));
    const others = [...new Set(knownJobs.filter(job => job.state === 'waiting' && job.chat !== chatKey()).map(job => job.name))];
    $('#deferred_others').text(others.length ? `못 받은 답변이 있는 다른 채팅: ${others.join(', ')}` : '');
}

/** 다른 기기에서 바뀐 내용까지 다시 읽어서 보여준다. */
async function reload() {
    try {
        showStatus(await readJobs());
    } catch (error) {
        console.warn('[deferred]', error);
    }
}

async function onToggle() {
    try {
        if (!settings.enabled) {
            if (oai_settings.chat_completion_source !== 'custom' || !oai_settings.custom_url) {
                toastr.warning('API 연결에서 디퍼드용 클플 프로필(Custom)을 먼저 선택해주세요.', TITLE);
                return;
            }
            try {
                await callWorker('ping');
            } catch (error) {
                toastr.error(`지금 연결된 주소가 디퍼드를 지원하지 않아요. (${error.message})`, TITLE);
                return;
            }
            settings.workerUrl = oai_settings.custom_url;
        }
        settings.enabled = !settings.enabled;
        saveSettingsDebounced();
        toastr.info(settings.enabled ? '디퍼드를 켰어요. 이 클플 주소로 보낼 때만 적용돼요.' : '디퍼드를 껐어요.', TITLE);
    } finally {
        render();
    }
}

async function chooseJob(jobs) {
    if (jobs.length < 2) return jobs[0];
    const list = $('<div class="deferred_list"><b>가져올 답변을 골라주세요</b></div>');
    jobs.forEach((job, index) => {
        const input = $('<input type="radio" name="deferred_job">').val(index).prop('checked', index === 0);
        list.append($('<label>').append(input, $('<span>').text(describeJob(job))));
    });
    const ok = await callGenericPopup(list, POPUP_TYPE.CONFIRM, '', { okButton: '가져오기', cancelButton: '닫기', allowVerticalScrolling: true });
    return ok ? jobs[Number(list.find('input:checked').val())] : null;
}

let fetching = false;

/** @param {() => object|Promise<object>} choose 가져올 접수를 고르는 함수 */
async function fetchJob(choose) {
    if (fetching) return;
    if (is_send_press) {
        toastr.info('지금 답변을 기다리는 중이에요.', TITLE);
        return;
    }
    if (!isWorkerSelected()) {
        toastr.warning('디퍼드용 클플 프로필을 선택한 뒤 다시 눌러주세요.', TITLE);
        return;
    }
    fetching = true;
    try {
        const job = await choose();
        if (job) await checkJob(job, true);
    } catch (error) {
        toastr.error(error.message, TITLE);
    } finally {
        fetching = false;
    }
}

$('#extensionsMenu').append('<div id="deferred_toggle" class="list-group-item flex-container flexGap5 interactable" tabindex="0"><div class="fa-solid fa-cloud-arrow-down extensionsMenuExtensionButton"></div><span></span></div>');
$('#rightSendForm').append('<div id="deferred_fetch" class="fa-solid fa-cloud-arrow-down interactable" tabindex="0" title="못 받은 디퍼드 답변 가져오기"></div>');
$('#extensions_settings2').append(`
    <div id="deferred_settings">
        <div class="inline-drawer">
            <div class="inline-drawer-toggle inline-drawer-header">
                <b>디퍼드</b>
                <div class="inline-drawer-icon fa-solid fa-circle-chevron-down down"></div>
            </div>
            <div class="inline-drawer-content">
                <label class="checkbox_label"><input id="deferred_enabled" type="checkbox"><span>디퍼드로 보내기</span></label>
                <hr>
                <b>지난 답변 가져오기</b>
                <small>지금 열린 채팅에서 7일 안에 보낸 요청이에요.</small>
                <div id="deferred_history"></div>
                <small id="deferred_others"></small>
            </div>
        </div>
    </div>`);
$('#deferred_toggle').on('click', onToggle);
$('#deferred_enabled').on('change', onToggle);
$('#deferred_fetch').on('click', () => fetchJob(() => chooseJob(unreceivedHere())));
$('#deferred_settings .inline-drawer-toggle').on('click', reload);
render();

eventSource.on(event_types.CHAT_COMPLETION_SETTINGS_READY, onBeforeSend);
eventSource.on(event_types.GENERATION_STARTED, onStarted);
eventSource.on(event_types.GENERATION_STOPPED, onStopped);
eventSource.on(event_types.GENERATION_ENDED, onEnded);
eventSource.on(event_types.MESSAGE_RECEIVED, onReceived);
eventSource.on(event_types.CHAT_CHANGED, onChatChanged);
// 다른 앱을 보다가 돌아오면 바로 확인한다
document.addEventListener('visibilitychange', () => {
    if (document.visibilityState !== 'visible') return;
    reload();
    poll?.tick();
});
