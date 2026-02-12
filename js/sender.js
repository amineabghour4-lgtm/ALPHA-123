/**
 * File Transfer App - Sender Module
 * Handles: PeerJS connection, file chunking, hash computation, retry logic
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
    // SENDER STATE
    // ============================================================
    
    const senderState = {
        peer: null,
        connections: new Map(), // peerId -> { conn, heartbeat }
        stateMachine: new StateMachine(STATES.IDLE),
        logger: null,
        selectedFiles: [],
        currentTransfer: null,
        stats: {
            totalFilesSent: 0,
            totalBytesSent: 0
        },
        transferHistory: [],
        retryCounters: new Map() // `${peerId}-${fileIndex}-${chunkIndex}` -> count
    };

    // ============================================================
    // INITIALIZATION
    // ============================================================

    function init() {
        senderState.logger = new Logger('logContainer').init();
        senderState.logger.info('Initializing sender...');

        // Setup state machine listener
        senderState.stateMachine.onTransition((from, to, reason) => {
            updateUI(to);
            senderState.logger.system(`State: ${from} → ${to}${reason ? ` (${reason})` : ''}`);
        });

        setupEventListeners();
        initializePeer();
    }

    // ============================================================
    // PEER INITIALIZATION
    // ============================================================

    function initializePeer() {
        const sessionId = generateSessionId();
        
        if (senderState.peer) {
            senderState.peer.destroy();
        }

        senderState.peer = new Peer(sessionId, {
            config: ICE_CONFIG,
            debug: 1
        });

        senderState.peer.on('open', (id) => {
            senderState.logger.success(`Session ready: ${id}`);
            document.getElementById('sessionId').value = id;
            updateStatusText('statusText', 'Ready - Waiting for connections');
            senderState.stateMachine.transition(STATES.IDLE, 'Peer opened');
        });

        senderState.peer.on('connection', handleIncomingConnection);

        senderState.peer.on('error', (err) => {
            senderState.logger.error(`Peer error: ${err.type} - ${err.message}`);
            if (err.type === 'unavailable-id') {
                senderState.logger.warning('Session ID unavailable, regenerating...');
                setTimeout(initializePeer, 1000);
            } else {
                senderState.stateMachine.transition(STATES.ERROR, err.message);
            }
        });

        senderState.peer.on('disconnected', () => {
            senderState.logger.warning('Disconnected from signaling server');
            senderState.stateMachine.transition(STATES.DISCONNECTED, 'Signaling disconnected');
        });

        // Monitor ICE connection state
        senderState.peer.on('call', () => {
            // Not used but log for debugging
            senderState.logger.info('Incoming call (not expected)');
        });
    }

    // ============================================================
    // CONNECTION HANDLING
    // ============================================================

    function handleIncomingConnection(conn) {
        senderState.logger.info(`Incoming connection from: ${conn.peer}`);

        conn.on('open', () => {
            senderState.logger.success(`Connected to peer: ${conn.peer}`);
            
            // Setup heartbeat
            const heartbeat = new HeartbeatManager(
                (msg) => conn.send(msg),
                () => handlePeerDisconnect(conn.peer)
            );
            heartbeat.start();

            senderState.connections.set(conn.peer, { conn, heartbeat });
            updateConnectionCount();
            
            if (senderState.stateMachine.state === STATES.IDLE) {
                senderState.stateMachine.transition(STATES.CONNECTED, 'Peer connected');
            }

            // Log ICE connection state changes
            if (conn.peerConnection) {
                conn.peerConnection.oniceconnectionstatechange = () => {
                    senderState.logger.info(`ICE state (${conn.peer}): ${conn.peerConnection.iceConnectionState}`);
                };
                conn.peerConnection.onconnectionstatechange = () => {
                    senderState.logger.info(`Connection state (${conn.peer}): ${conn.peerConnection.connectionState}`);
                };
            }
        });

        conn.on('data', (data) => handleMessage(conn.peer, data));

        conn.on('close', () => {
            senderState.logger.warning(`Connection closed: ${conn.peer}`);
            handlePeerDisconnect(conn.peer);
        });

        conn.on('error', (err) => {
            senderState.logger.error(`Connection error (${conn.peer}): ${err.message}`);
            handlePeerDisconnect(conn.peer);
        });
    }

    function handlePeerDisconnect(peerId) {
        const peerData = senderState.connections.get(peerId);
        if (peerData) {
            peerData.heartbeat.stop();
            senderState.connections.delete(peerId);
        }
        updateConnectionCount();
        
        if (senderState.connections.size === 0) {
            senderState.stateMachine.transition(STATES.IDLE, 'All peers disconnected');
        }
    }

    function handleMessage(peerId, data) {
        const validation = validateMessage(data);
        if (!validation.valid) {
            senderState.logger.warning(`Invalid message from ${peerId}: ${validation.error}`);
            return;
        }

        const peerData = senderState.connections.get(peerId);
        if (!peerData) return;

        switch (data.type) {
            case MESSAGE_TYPES.HEARTBEAT:
                peerData.heartbeat.receivedHeartbeat();
                break;

            case MESSAGE_TYPES.ERROR:
                handleErrorMessage(peerId, data);
                break;

            case MESSAGE_TYPES.SYSTEM:
                senderState.logger.info(`[${peerId}] ${data.message}`);
                break;

            default:
                senderState.logger.warning(`Unhandled message type: ${data.type}`);
        }
    }

    function handleErrorMessage(peerId, data) {
        if (data.missingChunkIndex !== undefined) {
            senderState.logger.warning(`Peer ${peerId} requests chunk ${data.missingChunkIndex}`);
            retryChunk(peerId, data.missingChunkIndex);
        } else if (data.message) {
            senderState.logger.error(`Error from ${peerId}: ${data.message}`);
        }
    }

    // ============================================================
    // FILE TRANSFER
    // ============================================================

    async function sendFilesToAllPeers() {
        if (senderState.selectedFiles.length === 0) {
            senderState.logger.warning('No files selected');
            return;
        }

        if (senderState.connections.size === 0) {
            senderState.logger.warning('No peers connected');
            return;
        }

        senderState.stateMachine.transition(STATES.TRANSFERRING, 'Starting transfer');
        showElement('transferSection');

        for (let i = 0; i < senderState.selectedFiles.length; i++) {
            const file = senderState.selectedFiles[i];
            
            try {
                await sendFileToAllPeers(file, i);
            } catch (err) {
                senderState.logger.error(`Failed to send ${file.name}: ${err.message}`);
                senderState.stateMachine.transition(STATES.ERROR, err.message);
                return;
            }
        }

        senderState.stateMachine.transition(STATES.COMPLETED, 'All files sent');
        setTimeout(() => {
            senderState.stateMachine.transition(STATES.CONNECTED, 'Ready for more');
            clearSelectedFiles();
        }, 2000);
    }

    async function sendFileToAllPeers(file, fileIndex) {
        senderState.logger.info(`Preparing: ${file.name} (${formatBytes(file.size)})`);
        setElementText('currentFile', file.name);

        // Compute hash BEFORE transfer
        senderState.logger.info('Computing SHA-256 hash...');
        const hash = await computeSHA256(file);
        senderState.logger.success(`Hash: ${hash.substring(0, 16)}...`);

        const totalChunks = calculateTotalChunks(file.size);

        // Send to all connected peers
        for (const [peerId, peerData] of senderState.connections) {
            try {
                await sendFileToSinglePeer(peerData.conn, file, fileIndex, hash, totalChunks);
            } catch (err) {
                senderState.logger.error(`Failed sending to ${peerId}: ${err.message}`);
                throw err;
            }
        }

        // Update stats
        senderState.stats.totalFilesSent++;
        senderState.stats.totalBytesSent += file.size;
        updateDashboard();
        addToHistory(file.name, file.size, true);
    }

    async function sendFileToSinglePeer(conn, file, fileIndex, hash, totalChunks) {
        // Send file metadata
        const metaMessage = createMessage(MESSAGE_TYPES.FILE_META, {
            fileIndex,
            fileName: file.name,
            fileSize: file.size,
            fileType: file.type,
            hash,
            totalChunks
        });
        conn.send(metaMessage);
        senderState.logger.info(`Sent metadata to ${conn.peer}`);

        // Store current transfer info
        senderState.currentTransfer = {
            file,
            fileIndex,
            hash,
            totalChunks,
            peerId: conn.peer
        };

        // Send chunks sequentially
        for (let chunkIndex = 0; chunkIndex < totalChunks; chunkIndex++) {
            const start = chunkIndex * CHUNK_SIZE;
            const end = Math.min(start + CHUNK_SIZE, file.size);
            const chunk = file.slice(start, end);
            const chunkData = await chunk.arrayBuffer();

            const chunkMessage = createMessage(MESSAGE_TYPES.FILE_CHUNK, {
                fileIndex,
                chunkIndex,
                totalChunks,
                data: chunkData
            });

            conn.send(chunkMessage);

            // Update progress
            const progress = ((chunkIndex + 1) / totalChunks) * 100;
            updateProgress('progressFill', 'progressText', progress);
            setElementText('transferredBytes', formatBytes((chunkIndex + 1) * CHUNK_SIZE));
            setElementText('totalBytes', `/ ${formatBytes(file.size)}`);
        }

        // Send completion message
        const completeMessage = createMessage(MESSAGE_TYPES.FILE_COMPLETE, {
            fileIndex,
            fileName: file.name,
            hash
        });
        conn.send(completeMessage);

        senderState.logger.success(`File sent: ${file.name}`);
    }

    // ============================================================
    // RETRY SYSTEM
    // ============================================================

    async function retryChunk(peerId, chunkIndex) {
        const transfer = senderState.currentTransfer;
        if (!transfer) {
            senderState.logger.error('No active transfer for retry');
            return;
        }

        const retryKey = `${peerId}-${transfer.fileIndex}-${chunkIndex}`;
        const retryCount = (senderState.retryCounters.get(retryKey) || 0) + 1;
        senderState.retryCounters.set(retryKey, retryCount);

        if (retryCount > MAX_RETRY_PER_CHUNK) {
            senderState.logger.error(`Max retries exceeded for chunk ${chunkIndex}`);
            senderState.stateMachine.transition(STATES.ERROR, 'Max retries exceeded');
            
            // Notify peer
            const peerData = senderState.connections.get(peerId);
            if (peerData) {
                peerData.conn.send(createMessage(MESSAGE_TYPES.ERROR, {
                    message: 'Transfer aborted: max retries exceeded'
                }));
            }
            return;
        }

        senderState.logger.info(`Retrying chunk ${chunkIndex} (attempt ${retryCount}/${MAX_RETRY_PER_CHUNK})`);

        const file = transfer.file;
        const start = chunkIndex * CHUNK_SIZE;
        const end = Math.min(start + CHUNK_SIZE, file.size);
        const chunk = file.slice(start, end);
        const chunkData = await chunk.arrayBuffer();

        const chunkMessage = createMessage(MESSAGE_TYPES.FILE_CHUNK, {
            fileIndex: transfer.fileIndex,
            chunkIndex,
            totalChunks: transfer.totalChunks,
            data: chunkData,
            isRetry: true
        });

        const peerData = senderState.connections.get(peerId);
        if (peerData) {
            peerData.conn.send(chunkMessage);
            senderState.logger.info(`Resent chunk ${chunkIndex}`);
        }
    }

    function clearRetryCounters() {
        senderState.retryCounters.clear();
    }

    // ============================================================
    // SESSION CONTROL
    // ============================================================

    function regenerateSession() {
        senderState.logger.info('Regenerating session...');
        
        // Disconnect all peers
        for (const [peerId, peerData] of senderState.connections) {
            peerData.heartbeat.stop();
            peerData.conn.close();
        }
        senderState.connections.clear();
        
        // Reinitialize peer
        senderState.stateMachine.reset();
        initializePeer();
        
        // Reset UI
        updateConnectionCount();
        clearSelectedFiles();
        clearRetryCounters();
    }

    function newSession() {
        senderState.logger.info('Starting new session (keeping connection)...');
        
        // Reset stats only
        senderState.stats = { totalFilesSent: 0, totalBytesSent: 0 };
        senderState.transferHistory = [];
        clearSelectedFiles();
        clearRetryCounters();
        updateDashboard();
        
        // Keep connections alive
        senderState.logger.success('New session ready');
    }

    // ============================================================
    // FILE SELECTION
    // ============================================================

    function handleFileSelect(files) {
        senderState.selectedFiles = Array.from(files);
        updateFileList();
        updateSendButton();
    }

    function clearSelectedFiles() {
        senderState.selectedFiles = [];
        updateFileList();
        updateSendButton();
    }

    function updateFileList() {
        const container = document.getElementById('selectedFiles');
        if (!container) return;

        if (senderState.selectedFiles.length === 0) {
            container.innerHTML = '';
            return;
        }

        container.innerHTML = senderState.selectedFiles.map((file, index) => `
            <div class="file-item">
                <span class="file-name">${escapeHtml(file.name)}</span>
                <span class="file-size">${formatBytes(file.size)}</span>
                <button class="btn btn-icon btn-remove" data-index="${index}" title="Remove">×</button>
            </div>
        `).join('');

        // Add remove handlers
        container.querySelectorAll('.btn-remove').forEach(btn => {
            btn.addEventListener('click', (e) => {
                const index = parseInt(e.target.dataset.index);
                senderState.selectedFiles.splice(index, 1);
                updateFileList();
                updateSendButton();
            });
        });
    }

    function updateSendButton() {
        const btn = document.getElementById('sendFilesBtn');
        if (btn) {
            btn.disabled = senderState.selectedFiles.length === 0 || senderState.connections.size === 0;
        }
    }

    // ============================================================
    // UI UPDATES
    // ============================================================

    function updateUI(state) {
        updateStatusIndicator('statusIndicator', state);
        updateStateBadge('stateBadge', state);

        const statusTexts = {
            [STATES.IDLE]: 'Ready - Waiting for connections',
            [STATES.CONNECTING]: 'Connecting...',
            [STATES.CONNECTED]: `Connected (${senderState.connections.size} peer${senderState.connections.size !== 1 ? 's' : ''})`,
            [STATES.TRANSFERRING]: 'Transferring files...',
            [STATES.COMPLETED]: 'Transfer completed!',
            [STATES.ERROR]: 'Error occurred',
            [STATES.DISCONNECTED]: 'Disconnected'
        };

        updateStatusText('statusText', statusTexts[state] || state);
    }

    function updateConnectionCount() {
        const count = senderState.connections.size;
        setElementText('connectedPeers', count.toString());
        
        // Update peers list
        const peersSection = document.getElementById('peersSection');
        const peersList = document.getElementById('peersList');
        
        if (count > 0) {
            showElement('peersSection');
            peersList.innerHTML = Array.from(senderState.connections.keys()).map(id => `
                <div class="peer-item">
                    <span class="peer-indicator connected"></span>
                    <span class="peer-id">${id}</span>
                </div>
            `).join('');
        } else {
            hideElement('peersSection');
        }

        updateSendButton();
        
        if (count > 0 && senderState.stateMachine.state === STATES.IDLE) {
            senderState.stateMachine.transition(STATES.CONNECTED, 'Peer connected');
        }
    }

    function updateDashboard() {
        setElementText('totalFilesSent', senderState.stats.totalFilesSent.toString());
        setElementText('totalBytesSent', formatBytes(senderState.stats.totalBytesSent));
        updateHistoryList();
    }

    function addToHistory(fileName, fileSize, success) {
        senderState.transferHistory.unshift({
            fileName,
            fileSize,
            success,
            timestamp: new Date().toLocaleString()
        });
        
        // Keep only last 20 entries
        if (senderState.transferHistory.length > 20) {
            senderState.transferHistory.pop();
        }
        
        updateHistoryList();
    }

    function updateHistoryList() {
        const container = document.getElementById('historyList');
        if (!container) return;

        if (senderState.transferHistory.length === 0) {
            container.innerHTML = '<p class="no-history">No transfer history yet</p>';
            return;
        }

        container.innerHTML = senderState.transferHistory.map(item => `
            <div class="history-item ${item.success ? 'success' : 'error'}">
                <span class="history-icon">${item.success ? '✓' : '✗'}</span>
                <span class="history-name">${escapeHtml(item.fileName)}</span>
                <span class="history-size">${formatBytes(item.fileSize)}</span>
                <span class="history-time">${item.timestamp}</span>
            </div>
        `).join('');
    }

    // ============================================================
    // EVENT LISTENERS
    // ============================================================

    function setupEventListeners() {
        // Copy session ID
        document.getElementById('copySessionBtn')?.addEventListener('click', () => {
            const sessionId = document.getElementById('sessionId').value;
            navigator.clipboard.writeText(sessionId).then(() => {
                senderState.logger.success('Session ID copied to clipboard');
            }).catch(() => {
                senderState.logger.error('Failed to copy session ID');
            });
        });

        // Regenerate session
        document.getElementById('regenerateSessionBtn')?.addEventListener('click', regenerateSession);

        // New session
        document.getElementById('newSessionBtn')?.addEventListener('click', newSession);

        // File drop zone
        const dropZone = document.getElementById('fileDropZone');
        const fileInput = document.getElementById('fileInput');

        dropZone?.addEventListener('click', () => fileInput?.click());

        dropZone?.addEventListener('dragover', (e) => {
            e.preventDefault();
            dropZone.classList.add('dragover');
        });

        dropZone?.addEventListener('dragleave', () => {
            dropZone.classList.remove('dragover');
        });

        dropZone?.addEventListener('drop', (e) => {
            e.preventDefault();
            dropZone.classList.remove('dragover');
            if (e.dataTransfer.files.length > 0) {
                handleFileSelect(e.dataTransfer.files);
            }
        });

        fileInput?.addEventListener('change', (e) => {
            if (e.target.files.length > 0) {
                handleFileSelect(e.target.files);
            }
        });

        // Send files
        document.getElementById('sendFilesBtn')?.addEventListener('click', sendFilesToAllPeers);

        // Clear logs
        document.getElementById('clearLogsBtn')?.addEventListener('click', () => {
            senderState.logger.clear();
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
        for (const [, peerData] of senderState.connections) {
            peerData.heartbeat.stop();
            peerData.conn.close();
        }
        if (senderState.peer) {
            senderState.peer.destroy();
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
