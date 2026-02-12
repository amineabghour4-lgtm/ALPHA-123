/**
 * File Transfer App - Receiver Module
 * Handles: Connection, chunk assembly, verification, saving, duplicate detection
 */

(function() {
    'use strict';

    // ============================================================
    // IMPORTS FROM COMMON
    // ============================================================
    const {
        CHUNK_SIZE,
        MAX_RETRY_PER_CHUNK,
        MESSAGE_TYPES,
        STATES,
        ICE_CONFIG,
        StateMachine,
        HashStore,
        Logger,
        HeartbeatManager,
        generateSessionId,
        computeSHA256,
        formatBytes,
        calculateTotalChunks,
        createMessage,
        validateMessage,
        updateStatusIndicator,
        updateStateBadge,
        updateStatusText,
        showElement,
        hideElement,
        setElementText,
        updateProgress
    } = window.FileTransferApp;

    // ============================================================
    // RECEIVER STATE
    // ============================================================

    const receiverState = {
        peer: null,
        connection: null,
        heartbeat: null,
        stateMachine: new StateMachine(STATES.IDLE),
        logger: null,
        hashStore: new HashStore(),
        
        // Current file transfer
        currentFile: null,
        chunks: [],
        receivedChunkIndices: new Set(),
        
        // File System Access API
        folderHandle: null,
        fsaSupported: false,
        
        // Stats
        stats: {
            totalFilesReceived: 0,
            totalBytesReceived: 0,
            duplicatesSkipped: 0
        },
        transferHistory: [],
        receivedFiles: [],
        
        // Speed calculation
        speedStats: {
            lastBytesReceived: 0,
            lastTimestamp: 0
        }
    };

    // ============================================================
    // INITIALIZATION
    // ============================================================

    function init() {
        receiverState.logger = new Logger('logContainer').init();
        receiverState.logger.info('Initializing receiver...');

        // Initialize hash store
        receiverState.hashStore.init().then(() => {
            receiverState.logger.info('Hash store ready');
        }).catch(err => {
            receiverState.logger.error(`Hash store error: ${err.message}`);
        });

        // Check File System Access API support
        checkFSASupport();

        // Setup state machine listener
        receiverState.stateMachine.onTransition((from, to, reason) => {
            updateUI(to);
            receiverState.logger.system(`State: ${from} → ${to}${reason ? ` (${reason})` : ''}`);
        });

        setupEventListeners();
        initializePeer();
    }

    // ============================================================
    // FILE SYSTEM ACCESS API
    // ============================================================

    function checkFSASupport() {
        receiverState.fsaSupported = 'showDirectoryPicker' in window;
        
        const fsaStatus = document.getElementById('fsaStatus');
        const selectFolderBtn = document.getElementById('selectFolderBtn');
        
        if (receiverState.fsaSupported) {
            if (window.isSecureContext) {
                fsaStatus.textContent = 'Select a folder to auto-save received files';
                showElement('selectFolderBtn');
                receiverState.logger.info('File System Access API supported');
            } else {
                fsaStatus.textContent = 'HTTPS required for folder selection. Files will download normally.';
                hideElement('selectFolderBtn');
                receiverState.logger.warning('HTTPS required for File System Access API');
            }
        } else {
            fsaStatus.textContent = 'Your browser does not support folder selection. Files will download normally.';
            hideElement('selectFolderBtn');
            receiverState.logger.info('File System Access API not supported, using fallback');
        }
    }

    async function selectFolder() {
        try {
            receiverState.folderHandle = await window.showDirectoryPicker({
                mode: 'readwrite'
            });
            
            const name = receiverState.folderHandle.name;
            setElementText('folderName', name);
            showElement('selectedFolder');
            hideElement('selectFolderBtn');
            
            receiverState.logger.success(`Save folder selected: ${name}`);
        } catch (err) {
            if (err.name !== 'AbortError') {
                receiverState.logger.error(`Folder selection failed: ${err.message}`);
            }
        }
    }

    async function saveToFolder(blob, fileName) {
        if (!receiverState.folderHandle) {
            return false;
        }

        try {
            const fileHandle = await receiverState.folderHandle.getFileHandle(fileName, { create: true });
            const writable = await fileHandle.createWritable();
            await writable.write(blob);
            await writable.close();
            receiverState.logger.success(`Saved to folder: ${fileName}`);
            return true;
        } catch (err) {
            receiverState.logger.error(`Folder save failed: ${err.message}`);
            return false;
        }
    }

    // ============================================================
    // PEER INITIALIZATION
    // ============================================================

    function initializePeer() {
        // Generate own ID for receiving
        const myId = 'rcv-' + generateSessionId();
        
        if (receiverState.peer) {
            receiverState.peer.destroy();
        }

        receiverState.peer = new Peer(myId, {
            config: ICE_CONFIG,
            debug: 1
        });

        receiverState.peer.on('open', (id) => {
            receiverState.logger.success(`Receiver ready: ${id}`);
            updateStatusText('statusText', 'Ready to connect');
        });

        receiverState.peer.on('error', (err) => {
            receiverState.logger.error(`Peer error: ${err.type} - ${err.message}`);
            
            if (err.type === 'peer-unavailable') {
                receiverState.logger.warning('Sender not found. Check the session ID.');
            }
            
            receiverState.stateMachine.transition(STATES.ERROR, err.message);
        });

        receiverState.peer.on('disconnected', () => {
            receiverState.logger.warning('Disconnected from signaling server');
            receiverState.stateMachine.transition(STATES.DISCONNECTED, 'Signaling disconnected');
        });
    }

    // ============================================================
    // CONNECTION HANDLING
    // ============================================================

    function connectToSender() {
        const peerId = document.getElementById('peerIdInput')?.value?.trim();
        
        if (!peerId) {
            receiverState.logger.warning('Please enter a session ID');
            return;
        }

        receiverState.logger.info(`Connecting to: ${peerId}`);
        receiverState.stateMachine.transition(STATES.CONNECTING, 'Initiating connection');

        const conn = receiverState.peer.connect(peerId, {
            reliable: true
        });

        conn.on('open', () => {
            receiverState.logger.success(`Connected to sender: ${peerId}`);
            receiverState.connection = conn;

            // Setup heartbeat
            receiverState.heartbeat = new HeartbeatManager(
                (msg) => conn.send(msg),
                handleDisconnect
            );
            receiverState.heartbeat.start();

            receiverState.stateMachine.transition(STATES.CONNECTED, 'Connection established');
            updateConnectUI(true);

            // Log ICE connection state changes
            if (conn.peerConnection) {
                conn.peerConnection.oniceconnectionstatechange = () => {
                    receiverState.logger.info(`ICE state: ${conn.peerConnection.iceConnectionState}`);
                };
                conn.peerConnection.onconnectionstatechange = () => {
                    receiverState.logger.info(`Connection state: ${conn.peerConnection.connectionState}`);
                };

                // Start speed monitoring
                startSpeedMonitoring(conn.peerConnection);
            }
        });

        conn.on('data', handleMessage);

        conn.on('close', () => {
            receiverState.logger.warning('Connection closed');
            handleDisconnect();
        });

        conn.on('error', (err) => {
            receiverState.logger.error(`Connection error: ${err.message}`);
            receiverState.stateMachine.transition(STATES.ERROR, err.message);
        });
    }

    function disconnect() {
        if (receiverState.heartbeat) {
            receiverState.heartbeat.stop();
            receiverState.heartbeat = null;
        }
        
        if (receiverState.connection) {
            receiverState.connection.close();
            receiverState.connection = null;
        }

        receiverState.stateMachine.transition(STATES.IDLE, 'User disconnected');
        updateConnectUI(false);
        clearCurrentTransfer();
    }

    function handleDisconnect() {
        if (receiverState.heartbeat) {
            receiverState.heartbeat.stop();
            receiverState.heartbeat = null;
        }
        
        receiverState.connection = null;
        receiverState.stateMachine.transition(STATES.DISCONNECTED, 'Connection lost');
        updateConnectUI(false);
    }

    function updateConnectUI(connected) {
        const connectBtn = document.getElementById('connectBtn');
        const disconnectBtn = document.getElementById('disconnectBtn');
        const peerIdInput = document.getElementById('peerIdInput');

        if (connected) {
            hideElement('connectBtn');
            showElement('disconnectBtn');
            if (peerIdInput) peerIdInput.disabled = true;
        } else {
            showElement('connectBtn');
            hideElement('disconnectBtn');
            if (peerIdInput) peerIdInput.disabled = false;
        }
    }

    // ============================================================
    // MESSAGE HANDLING
    // ============================================================

    function handleMessage(data) {
        const validation = validateMessage(data);
        if (!validation.valid) {
            receiverState.logger.warning(`Invalid message: ${validation.error}`);
            return;
        }

        // Handle heartbeat
        if (data.type === MESSAGE_TYPES.HEARTBEAT) {
            if (receiverState.heartbeat) {
                receiverState.heartbeat.receivedHeartbeat();
            }
            return;
        }

        switch (data.type) {
            case MESSAGE_TYPES.FILE_META:
                handleFileMeta(data);
                break;

            case MESSAGE_TYPES.FILE_CHUNK:
                handleFileChunk(data);
                break;

            case MESSAGE_TYPES.FILE_COMPLETE:
                handleFileComplete(data);
                break;

            case MESSAGE_TYPES.ERROR:
                receiverState.logger.error(`Sender error: ${data.message}`);
                if (data.message?.includes('aborted')) {
                    receiverState.stateMachine.transition(STATES.ERROR, 'Transfer aborted by sender');
                    clearCurrentTransfer();
                }
                break;

            case MESSAGE_TYPES.WARNING:
                receiverState.logger.warning(`Sender warning: ${data.message}`);
                break;

            case MESSAGE_TYPES.SYSTEM:
                receiverState.logger.info(`[Sender] ${data.message}`);
                break;

            default:
                receiverState.logger.warning(`Unknown message type: ${data.type}`);
        }
    }

    // ============================================================
    // FILE RECEPTION
    // ============================================================

    function handleFileMeta(data) {
        receiverState.logger.info(`Receiving: ${data.fileName} (${formatBytes(data.fileSize)})`);
        
        // Initialize chunk storage
        receiverState.currentFile = {
            fileIndex: data.fileIndex,
            fileName: data.fileName,
            fileSize: data.fileSize,
            fileType: data.fileType,
            hash: data.hash,
            totalChunks: data.totalChunks
        };
        
        receiverState.chunks = new Array(data.totalChunks);
        receiverState.receivedChunkIndices.clear();

        receiverState.stateMachine.transition(STATES.TRANSFERRING, 'Receiving file');
        showElement('transferSection');
        setElementText('currentFile', data.fileName);
        updateProgress('progressFill', 'progressText', 0);
        setElementText('transferredBytes', '0 B');
        setElementText('totalBytes', `/ ${formatBytes(data.fileSize)}`);
    }

    function handleFileChunk(data) {
        if (!receiverState.currentFile) {
            receiverState.logger.warning('Received chunk without file meta');
            return;
        }

        const { chunkIndex, totalChunks } = data;

        // Validate totalChunks matches
        if (totalChunks !== receiverState.currentFile.totalChunks) {
            receiverState.logger.error(`Chunk count mismatch: expected ${receiverState.currentFile.totalChunks}, got ${totalChunks}`);
            requestMissingChunk(chunkIndex);
            return;
        }

        // Store chunk
        receiverState.chunks[chunkIndex] = data.data;
        receiverState.receivedChunkIndices.add(chunkIndex);

        // Update progress
        const progress = (receiverState.receivedChunkIndices.size / totalChunks) * 100;
        updateProgress('progressFill', 'progressText', progress);
        
        const bytesReceived = receiverState.receivedChunkIndices.size * CHUNK_SIZE;
        setElementText('transferredBytes', formatBytes(Math.min(bytesReceived, receiverState.currentFile.fileSize)));
    }

    async function handleFileComplete(data) {
        receiverState.logger.info('Transfer complete, verifying...');
        receiverState.stateMachine.transition(STATES.VERIFYING, 'Verifying integrity');

        // Check for missing chunks
        const missingChunks = findMissingChunks();
        if (missingChunks.length > 0) {
            receiverState.logger.error(`Missing ${missingChunks.length} chunks`);
            for (const index of missingChunks.slice(0, 3)) { // Request up to 3 at a time
                requestMissingChunk(index);
            }
            receiverState.stateMachine.transition(STATES.ERROR, 'Missing chunks');
            return;
        }

        // Reconstruct file
        const blob = reconstructFile();
        if (!blob) {
            receiverState.logger.error('Failed to reconstruct file');
            receiverState.stateMachine.transition(STATES.ERROR, 'Reconstruction failed');
            return;
        }

        // Compute hash AFTER reconstruction
        receiverState.logger.info('Computing SHA-256 hash...');
        const computedHash = await computeSHA256(blob);
        receiverState.logger.info(`Computed: ${computedHash.substring(0, 16)}...`);
        receiverState.logger.info(`Expected: ${data.hash.substring(0, 16)}...`);

        // Compare hashes
        if (computedHash !== data.hash) {
            receiverState.logger.error('HASH MISMATCH - File corrupted!');
            receiverState.stateMachine.transition(STATES.ERROR, 'Hash mismatch');
            clearCurrentTransfer();
            return;
        }

        receiverState.logger.success('Hash verified successfully');

        // Check for duplicate
        const isDuplicate = await receiverState.hashStore.checkDuplicate(computedHash);
        if (isDuplicate) {
            receiverState.logger.warning(`Duplicate file detected: ${data.fileName}`);
            receiverState.stats.duplicatesSkipped++;
            setElementText('duplicatesSkipped', receiverState.stats.duplicatesSkipped.toString());
            addToHistory(data.fileName, receiverState.currentFile.fileSize, false, 'duplicate');
            
            receiverState.stateMachine.transition(STATES.COMPLETED, 'Duplicate skipped');
            clearCurrentTransfer();
            return;
        }

        // Save file
        receiverState.stateMachine.transition(STATES.SAVING, 'Saving file');
        await saveFile(blob, data.fileName, computedHash);
    }

    function findMissingChunks() {
        const missing = [];
        for (let i = 0; i < receiverState.currentFile.totalChunks; i++) {
            if (!receiverState.receivedChunkIndices.has(i)) {
                missing.push(i);
            }
        }
        return missing;
    }

    function requestMissingChunk(chunkIndex) {
        if (receiverState.connection) {
            receiverState.logger.info(`Requesting missing chunk: ${chunkIndex}`);
            receiverState.connection.send(createMessage(MESSAGE_TYPES.ERROR, {
                missingChunkIndex: chunkIndex
            }));
        }
    }

    function reconstructFile() {
        try {
            const blobParts = receiverState.chunks.map(chunk => {
                if (chunk instanceof ArrayBuffer) {
                    return new Uint8Array(chunk);
                }
                return chunk;
            });
            
            return new Blob(blobParts, { type: receiverState.currentFile.fileType || 'application/octet-stream' });
        } catch (err) {
            receiverState.logger.error(`Reconstruction error: ${err.message}`);
            return null;
        }
    }

    async function saveFile(blob, fileName, hash) {
        try {
            // Try File System Access API first
            if (receiverState.folderHandle) {
                const saved = await saveToFolder(blob, fileName);
                if (saved) {
                    await finalizeSave(fileName, blob.size, hash);
                    return;
                }
            }

            // Fallback to download
            downloadFile(blob, fileName);
            await finalizeSave(fileName, blob.size, hash);

        } catch (err) {
            receiverState.logger.error(`Save error: ${err.message}`);
            receiverState.stateMachine.transition(STATES.ERROR, 'Save failed');
        }
    }

    function downloadFile(blob, fileName) {
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = fileName;
        a.style.display = 'none';
        document.body.appendChild(a);
        a.click();
        document.body.removeChild(a);
        URL.revokeObjectURL(url);
        receiverState.logger.success(`Downloaded: ${fileName}`);
    }

    async function finalizeSave(fileName, fileSize, hash) {
        // Store hash for duplicate detection
        await receiverState.hashStore.storeHash(hash, fileName, fileSize);

        // Update stats
        receiverState.stats.totalFilesReceived++;
        receiverState.stats.totalBytesReceived += fileSize;
        updateDashboard();

        // Add to received files list
        addReceivedFile(fileName, fileSize);
        addToHistory(fileName, fileSize, true);

        receiverState.stateMachine.transition(STATES.COMPLETED, 'File saved');
        
        // Clear transfer data (memory safety)
        clearCurrentTransfer();

        // Return to connected state
        setTimeout(() => {
            if (receiverState.connection) {
                receiverState.stateMachine.transition(STATES.CONNECTED, 'Ready for more');
            }
        }, 2000);
    }

    function clearCurrentTransfer() {
        receiverState.currentFile = null;
        receiverState.chunks = [];
        receiverState.receivedChunkIndices.clear();
    }

    // ============================================================
    // SPEED MONITORING
    // ============================================================

    function startSpeedMonitoring(peerConnection) {
        const speedInterval = setInterval(async () => {
            if (!receiverState.connection || receiverState.stateMachine.state !== STATES.TRANSFERRING) {
                clearInterval(speedInterval);
                return;
            }

            try {
                const stats = await peerConnection.getStats();
                let bytesReceived = 0;

                stats.forEach(report => {
                    if (report.type === 'inbound-rtp' || report.type === 'transport') {
                        if (report.bytesReceived) {
                            bytesReceived = report.bytesReceived;
                        }
                    }
                });

                const now = Date.now();
                const timeDelta = (now - receiverState.speedStats.lastTimestamp) / 1000;
                const bytesDelta = bytesReceived - receiverState.speedStats.lastBytesReceived;

                if (timeDelta > 0 && receiverState.speedStats.lastTimestamp > 0) {
                    const speed = bytesDelta / timeDelta;
                    const speedMBps = (speed / (1024 * 1024)).toFixed(2);
                    setElementText('transferSpeed', `${speedMBps} MB/s`);
                }

                receiverState.speedStats.lastBytesReceived = bytesReceived;
                receiverState.speedStats.lastTimestamp = now;

            } catch (err) {
                // Stats not available
            }
        }, 1000);
    }

    // ============================================================
    // UI UPDATES
    // ============================================================

    function updateUI(state) {
        updateStatusIndicator('statusIndicator', state);
        updateStateBadge('stateBadge', state);

        const statusTexts = {
            [STATES.IDLE]: 'Not connected',
            [STATES.CONNECTING]: 'Connecting...',
            [STATES.CONNECTED]: 'Connected to sender',
            [STATES.TRANSFERRING]: 'Receiving file...',
            [STATES.VERIFYING]: 'Verifying integrity...',
            [STATES.SAVING]: 'Saving file...',
            [STATES.COMPLETED]: 'Transfer completed!',
            [STATES.ERROR]: 'Error occurred',
            [STATES.DISCONNECTED]: 'Disconnected'
        };

        updateStatusText('statusText', statusTexts[state] || state);
    }

    function updateDashboard() {
        setElementText('totalFilesReceived', receiverState.stats.totalFilesReceived.toString());
        setElementText('totalBytesReceived', formatBytes(receiverState.stats.totalBytesReceived));
        setElementText('duplicatesSkipped', receiverState.stats.duplicatesSkipped.toString());
        updateHistoryList();
    }

    function addReceivedFile(fileName, fileSize) {
        receiverState.receivedFiles.unshift({
            fileName,
            fileSize,
            timestamp: new Date().toLocaleString()
        });

        showElement('receivedSection');
        updateReceivedFilesList();
    }

    function updateReceivedFilesList() {
        const container = document.getElementById('receivedFilesList');
        if (!container) return;

        container.innerHTML = receiverState.receivedFiles.map(file => `
            <div class="received-file-item">
                <span class="file-icon">📄</span>
                <span class="file-name">${escapeHtml(file.fileName)}</span>
                <span class="file-size">${formatBytes(file.fileSize)}</span>
                <span class="file-time">${file.timestamp}</span>
            </div>
        `).join('');
    }

    function addToHistory(fileName, fileSize, success, reason = '') {
        receiverState.transferHistory.unshift({
            fileName,
            fileSize,
            success,
            reason,
            timestamp: new Date().toLocaleString()
        });

        if (receiverState.transferHistory.length > 20) {
            receiverState.transferHistory.pop();
        }

        updateHistoryList();
    }

    function updateHistoryList() {
        const container = document.getElementById('historyList');
        if (!container) return;

        if (receiverState.transferHistory.length === 0) {
            container.innerHTML = '<p class="no-history">No transfer history yet</p>';
            return;
        }

        container.innerHTML = receiverState.transferHistory.map(item => `
            <div class="history-item ${item.success ? 'success' : 'warning'}">
                <span class="history-icon">${item.success ? '✓' : item.reason === 'duplicate' ? '⚠' : '✗'}</span>
                <span class="history-name">${escapeHtml(item.fileName)}</span>
                <span class="history-size">${formatBytes(item.fileSize)}</span>
                ${item.reason ? `<span class="history-reason">(${item.reason})</span>` : ''}
                <span class="history-time">${item.timestamp}</span>
            </div>
        `).join('');
    }

    // ============================================================
    // EVENT LISTENERS
    // ============================================================

    function setupEventListeners() {
        // Connect button
        document.getElementById('connectBtn')?.addEventListener('click', connectToSender);

        // Disconnect button
        document.getElementById('disconnectBtn')?.addEventListener('click', disconnect);

        // Enter key in session ID input
        document.getElementById('peerIdInput')?.addEventListener('keypress', (e) => {
            if (e.key === 'Enter') {
                connectToSender();
            }
        });

        // Select folder button
        document.getElementById('selectFolderBtn')?.addEventListener('click', selectFolder);

        // Change folder button
        document.getElementById('changeFolderBtn')?.addEventListener('click', () => {
            hideElement('selectedFolder');
            showElement('selectFolderBtn');
            receiverState.folderHandle = null;
        });

        // Clear logs
        document.getElementById('clearLogsBtn')?.addEventListener('click', () => {
            receiverState.logger.clear();
        });
    }

    // ============================================================
    // HELPERS
    // ============================================================

    function escapeHtml(text) {
        const div = document.createElement('div');
        div.textContent = text;
        return div.innerHTML;
    }

    // ============================================================
    // CLEANUP
    // ============================================================

    window.addEventListener('beforeunload', () => {
        if (receiverState.heartbeat) {
            receiverState.heartbeat.stop();
        }
        if (receiverState.connection) {
            receiverState.connection.close();
        }
        if (receiverState.peer) {
            receiverState.peer.destroy();
        }
    });

    // ============================================================
    // INIT ON DOM READY
    // ============================================================

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', init);
    } else {
        init();
    }

})();
