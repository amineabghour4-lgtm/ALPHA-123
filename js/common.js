/**
 * File Transfer App - Common Module
 * Contains: State Machine, Constants, Utilities, IndexedDB Handler
 */

// ============================================================
// CONSTANTS
// ============================================================

const CHUNK_SIZE = 65536; // 64KB - HARD LIMIT, NEVER CHANGE
const HEARTBEAT_INTERVAL = 5000; // 5 seconds
const HEARTBEAT_TIMEOUT = 15000; // 15 seconds
const MAX_RETRY_PER_CHUNK = 3;
const CACHE_VERSION = 'ftapp-cache-v1';
const DB_NAME = 'FileTransferAppDB';
const DB_VERSION = 1;
const HASH_STORE = 'fileHashes';

// Message Types - STRICT PROTOCOL
const MESSAGE_TYPES = Object.freeze({
    FILE_META: 'file-meta',
    FILE_CHUNK: 'file-chunk',
    FILE_COMPLETE: 'file-complete',
    ERROR: 'error',
    WARNING: 'warning',
    SYSTEM: 'system',
    HEARTBEAT: 'heartbeat'
});

// Connection States - FINITE STATE MACHINE
const STATES = Object.freeze({
    IDLE: 'idle',
    CONNECTING: 'connecting',
    CONNECTED: 'connected',
    TRANSFERRING: 'transferring',
    VERIFYING: 'verifying',
    SAVING: 'saving',
    COMPLETED: 'completed',
    ERROR: 'error',
    DISCONNECTED: 'disconnected'
});

// Valid State Transitions
const STATE_TRANSITIONS = Object.freeze({
    [STATES.IDLE]: [STATES.CONNECTING, STATES.ERROR],
    [STATES.CONNECTING]: [STATES.CONNECTED, STATES.ERROR, STATES.DISCONNECTED],
    [STATES.CONNECTED]: [STATES.TRANSFERRING, STATES.ERROR, STATES.DISCONNECTED, STATES.IDLE],
    [STATES.TRANSFERRING]: [STATES.VERIFYING, STATES.CONNECTED, STATES.ERROR, STATES.DISCONNECTED],
    [STATES.VERIFYING]: [STATES.SAVING, STATES.ERROR, STATES.DISCONNECTED],
    [STATES.SAVING]: [STATES.COMPLETED, STATES.ERROR, STATES.DISCONNECTED],
    [STATES.COMPLETED]: [STATES.CONNECTED, STATES.TRANSFERRING, STATES.IDLE, STATES.DISCONNECTED],
    [STATES.ERROR]: [STATES.IDLE, STATES.CONNECTING, STATES.DISCONNECTED],
    [STATES.DISCONNECTED]: [STATES.IDLE, STATES.CONNECTING]
});

// ICE Configuration - EXPLICIT
const ICE_CONFIG = Object.freeze({
    iceServers: [
        { urls: 'stun:stun.l.google.com:19302' }
    ]
});

// ============================================================
// STATE MACHINE
// ============================================================

class StateMachine {
    constructor(initialState = STATES.IDLE) {
        this._state = initialState;
        this._listeners = [];
        this._transitionLog = [];
    }

    get state() {
        return this._state;
    }

    get log() {
        return [...this._transitionLog];
    }

    canTransition(newState) {
        const allowed = STATE_TRANSITIONS[this._state];
        return allowed && allowed.includes(newState);
    }

    transition(newState, reason = '') {
        if (this._state === newState) {
            return true; // No-op for same state
        }

        if (!this.canTransition(newState)) {
            const error = `Invalid transition: ${this._state} → ${newState}`;
            console.error(`[StateMachine] ${error}`);
            this._logTransition(this._state, newState, false, reason || error);
            return false;
        }

        const previousState = this._state;
        this._state = newState;
        this._logTransition(previousState, newState, true, reason);
        this._notifyListeners(previousState, newState, reason);
        return true;
    }

    _logTransition(from, to, success, reason) {
        const entry = {
            timestamp: new Date().toISOString(),
            from,
            to,
            success,
            reason
        };
        this._transitionLog.push(entry);
        console.log(`[StateMachine] ${from} → ${to} (${success ? 'OK' : 'BLOCKED'}) ${reason}`);
    }

    onTransition(callback) {
        this._listeners.push(callback);
        return () => {
            const index = this._listeners.indexOf(callback);
            if (index > -1) this._listeners.splice(index, 1);
        };
    }

    _notifyListeners(from, to, reason) {
        this._listeners.forEach(cb => {
            try {
                cb(from, to, reason);
            } catch (e) {
                console.error('[StateMachine] Listener error:', e);
            }
        });
    }

    reset() {
        this._state = STATES.IDLE;
        this._transitionLog = [];
    }
}

// ============================================================
// UTILITIES
// ============================================================

/**
 * Generate secure random session ID
 */
function generateSessionId() {
    const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZabcdefghjkmnpqrstuvwxyz23456789';
    const array = new Uint8Array(12);
    crypto.getRandomValues(array);
    return Array.from(array, byte => chars[byte % chars.length]).join('');
}

/**
 * Compute SHA-256 hash of ArrayBuffer or Blob
 */
async function computeSHA256(data) {
    let buffer;
    if (data instanceof Blob) {
        buffer = await data.arrayBuffer();
    } else if (data instanceof ArrayBuffer) {
        buffer = data;
    } else {
        throw new Error('Invalid data type for hashing');
    }
    
    const hashBuffer = await crypto.subtle.digest('SHA-256', buffer);
    const hashArray = Array.from(new Uint8Array(hashBuffer));
    return hashArray.map(b => b.toString(16).padStart(2, '0')).join('');
}

/**
 * Format bytes to human readable string
 */
function formatBytes(bytes, decimals = 2) {
    if (bytes === 0) return '0 B';
    const k = 1024;
    const dm = decimals < 0 ? 0 : decimals;
    const sizes = ['B', 'KB', 'MB', 'GB', 'TB'];
    const i = Math.floor(Math.log(bytes) / Math.log(k));
    return parseFloat((bytes / Math.pow(k, i)).toFixed(dm)) + ' ' + sizes[i];
}

/**
 * Format timestamp
 */
function formatTimestamp() {
    return new Date().toLocaleTimeString();
}

/**
 * Calculate total chunks for a file
 */
function calculateTotalChunks(fileSize) {
    return Math.ceil(fileSize / CHUNK_SIZE);
}

/**
 * Validate message structure
 */
function validateMessage(message) {
    if (!message || typeof message !== 'object') {
        return { valid: false, error: 'Message must be an object' };
    }
    
    if (!message.type || !Object.values(MESSAGE_TYPES).includes(message.type)) {
        return { valid: false, error: `Invalid message type: ${message.type}` };
    }
    
    return { valid: true };
}

/**
 * Create structured message
 */
function createMessage(type, payload = {}) {
    if (!Object.values(MESSAGE_TYPES).includes(type)) {
        throw new Error(`Invalid message type: ${type}`);
    }
    return { type, ...payload, timestamp: Date.now() };
}

// ============================================================
// INDEXEDDB HANDLER
// ============================================================

class HashStore {
    constructor() {
        this.db = null;
        this._initPromise = null;
    }

    async init() {
        if (this.db) return this.db;
        if (this._initPromise) return this._initPromise;

        this._initPromise = new Promise((resolve, reject) => {
            const request = indexedDB.open(DB_NAME, DB_VERSION);

            request.onerror = () => {
                console.error('[HashStore] Failed to open database:', request.error);
                reject(request.error);
            };

            request.onsuccess = () => {
                this.db = request.result;
                console.log('[HashStore] Database initialized');
                resolve(this.db);
            };

            request.onupgradeneeded = (event) => {
                const db = event.target.result;
                if (!db.objectStoreNames.contains(HASH_STORE)) {
                    const store = db.createObjectStore(HASH_STORE, { keyPath: 'hash' });
                    store.createIndex('timestamp', 'timestamp', { unique: false });
                    console.log('[HashStore] Object store created');
                }
            };
        });

        return this._initPromise;
    }

    async checkDuplicate(hash) {
        await this.init();
        return new Promise((resolve, reject) => {
            const transaction = this.db.transaction([HASH_STORE], 'readonly');
            const store = transaction.objectStore(HASH_STORE);
            const request = store.get(hash);

            request.onsuccess = () => {
                resolve(request.result !== undefined);
            };

            request.onerror = () => {
                console.error('[HashStore] Check duplicate error:', request.error);
                reject(request.error);
            };
        });
    }

    async storeHash(hash, filename, fileSize) {
        await this.init();
        return new Promise((resolve, reject) => {
            const transaction = this.db.transaction([HASH_STORE], 'readwrite');
            const store = transaction.objectStore(HASH_STORE);
            const record = {
                hash,
                filename,
                fileSize,
                timestamp: Date.now()
            };
            const request = store.put(record);

            request.onsuccess = () => {
                console.log('[HashStore] Hash stored:', hash.substring(0, 16) + '...');
                resolve(true);
            };

            request.onerror = () => {
                console.error('[HashStore] Store hash error:', request.error);
                reject(request.error);
            };
        });
    }

    async getAllHashes() {
        await this.init();
        return new Promise((resolve, reject) => {
            const transaction = this.db.transaction([HASH_STORE], 'readonly');
            const store = transaction.objectStore(HASH_STORE);
            const request = store.getAll();

            request.onsuccess = () => {
                resolve(request.result);
            };

            request.onerror = () => {
                reject(request.error);
            };
        });
    }

    async clearOldHashes(daysOld = 30) {
        await this.init();
        const cutoff = Date.now() - (daysOld * 24 * 60 * 60 * 1000);
        
        return new Promise((resolve, reject) => {
            const transaction = this.db.transaction([HASH_STORE], 'readwrite');
            const store = transaction.objectStore(HASH_STORE);
            const index = store.index('timestamp');
            const range = IDBKeyRange.upperBound(cutoff);
            const request = index.openCursor(range);
            let deleted = 0;

            request.onsuccess = (event) => {
                const cursor = event.target.result;
                if (cursor) {
                    cursor.delete();
                    deleted++;
                    cursor.continue();
                } else {
                    console.log(`[HashStore] Cleared ${deleted} old hashes`);
                    resolve(deleted);
                }
            };

            request.onerror = () => {
                reject(request.error);
            };
        });
    }
}

// ============================================================
// LOGGER
// ============================================================

class Logger {
    constructor(containerId) {
        this.container = null;
        this.containerId = containerId;
        this.maxEntries = 100;
    }

    init() {
        this.container = document.getElementById(this.containerId);
        return this;
    }

    log(message, type = 'info') {
        const timestamp = formatTimestamp();
        const entry = document.createElement('div');
        entry.className = `log-entry ${type}`;
        entry.innerHTML = `<span class="log-time">[${timestamp}]</span> ${this._escapeHtml(message)}`;
        
        if (this.container) {
            this.container.appendChild(entry);
            
            // Limit entries
            while (this.container.children.length > this.maxEntries) {
                this.container.removeChild(this.container.firstChild);
            }
            
            // Auto-scroll
            this.container.scrollTop = this.container.scrollHeight;
        }
        
        // Also console log
        const consoleMethod = type === 'error' ? 'error' : type === 'warning' ? 'warn' : 'log';
        console[consoleMethod](`[${type.toUpperCase()}] ${message}`);
    }

    info(message) {
        this.log(message, 'info');
    }

    success(message) {
        this.log(message, 'success');
    }

    warning(message) {
        this.log(message, 'warning');
    }

    error(message) {
        this.log(message, 'error');
    }

    system(message) {
        this.log(message, 'system');
    }

    clear() {
        if (this.container) {
            this.container.innerHTML = '';
        }
    }

    _escapeHtml(text) {
        const div = document.createElement('div');
        div.textContent = text;
        return div.innerHTML;
    }
}

// ============================================================
// UI HELPERS
// ============================================================

function updateStatusIndicator(elementId, state) {
    const indicator = document.getElementById(elementId);
    if (!indicator) return;

    indicator.className = 'status-indicator';
    
    switch (state) {
        case STATES.CONNECTED:
        case STATES.COMPLETED:
            indicator.classList.add('connected');
            break;
        case STATES.CONNECTING:
        case STATES.TRANSFERRING:
        case STATES.VERIFYING:
        case STATES.SAVING:
            indicator.classList.add('connecting');
            break;
        case STATES.ERROR:
            indicator.classList.add('error');
            break;
        case STATES.DISCONNECTED:
            indicator.classList.add('disconnected');
            break;
        default:
            indicator.classList.add('idle');
    }
}

function updateStateBadge(elementId, state) {
    const badge = document.getElementById(elementId);
    if (!badge) return;
    badge.textContent = state;
    badge.className = `state-badge state-${state}`;
}

function updateStatusText(elementId, text) {
    const element = document.getElementById(elementId);
    if (element) element.textContent = text;
}

function showElement(elementId) {
    const element = document.getElementById(elementId);
    if (element) element.style.display = '';
}

function hideElement(elementId) {
    const element = document.getElementById(elementId);
    if (element) element.style.display = 'none';
}

function setElementText(elementId, text) {
    const element = document.getElementById(elementId);
    if (element) element.textContent = text;
}

function updateProgress(fillId, textId, percentage) {
    const fill = document.getElementById(fillId);
    const text = document.getElementById(textId);
    if (fill) fill.style.width = `${percentage}%`;
    if (text) text.textContent = `${Math.round(percentage)}%`;
}

// ============================================================
// HEARTBEAT MANAGER
// ============================================================

class HeartbeatManager {
    constructor(sendCallback, onTimeoutCallback) {
        this._sendCallback = sendCallback;
        this._onTimeoutCallback = onTimeoutCallback;
        this._sendInterval = null;
        this._lastReceived = null;
        this._checkInterval = null;
    }

    start() {
        this.stop();
        this._lastReceived = Date.now();

        // Send heartbeat every 5 seconds
        this._sendInterval = setInterval(() => {
            try {
                this._sendCallback(createMessage(MESSAGE_TYPES.HEARTBEAT));
            } catch (e) {
                console.error('[Heartbeat] Send error:', e);
            }
        }, HEARTBEAT_INTERVAL);

        // Check for timeout every second
        this._checkInterval = setInterval(() => {
            const elapsed = Date.now() - this._lastReceived;
            if (elapsed > HEARTBEAT_TIMEOUT) {
                console.warn('[Heartbeat] Timeout detected');
                this.stop();
                this._onTimeoutCallback();
            }
        }, 1000);

        console.log('[Heartbeat] Started');
    }

    receivedHeartbeat() {
        this._lastReceived = Date.now();
    }

    stop() {
        if (this._sendInterval) {
            clearInterval(this._sendInterval);
            this._sendInterval = null;
        }
        if (this._checkInterval) {
            clearInterval(this._checkInterval);
            this._checkInterval = null;
        }
        console.log('[Heartbeat] Stopped');
    }
}

// ============================================================
// EXPORTS (Global for non-module scripts)
// ============================================================

window.FileTransferApp = {
    // Constants
    CHUNK_SIZE,
    HEARTBEAT_INTERVAL,
    HEARTBEAT_TIMEOUT,
    MAX_RETRY_PER_CHUNK,
    CACHE_VERSION,
    MESSAGE_TYPES,
    STATES,
    STATE_TRANSITIONS,
    ICE_CONFIG,
    
    // Classes
    StateMachine,
    HashStore,
    Logger,
    HeartbeatManager,
    
    // Functions
    generateSessionId,
    computeSHA256,
    formatBytes,
    formatTimestamp,
    calculateTotalChunks,
    validateMessage,
    createMessage,
    
    // UI Helpers
    updateStatusIndicator,
    updateStateBadge,
    updateStatusText,
    showElement,
    hideElement,
    setElementText,
    updateProgress
};
