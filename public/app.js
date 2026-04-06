/* ========================================
   Flash Transfer - Client Application
   ======================================== */

(function () {
    'use strict';

    // ========================================
    // State
    // ========================================

    const state = {
        ws: null,
        files: [],
        devices: [],
        deviceId: localStorage.getItem('ft-device-id') || generateId(),
        deviceName: localStorage.getItem('ft-device-name') || detectDeviceName(),
        connected: false,
        uploading: false,
    };

    localStorage.setItem('ft-device-id', state.deviceId);
    localStorage.setItem('ft-device-name', state.deviceName);

    // ========================================
    // Utilities
    // ========================================

    function generateId() {
        return 'xxxxxxxx-xxxx-4xxx-yxxx'.replace(/[xy]/g, c => {
            const r = Math.random() * 16 | 0;
            return (c === 'x' ? r : (r & 0x3 | 0x8)).toString(16);
        });
    }

    function detectDeviceName() {
        const ua = navigator.userAgent;
        if (/iPhone/i.test(ua)) return '📱 iPhone';
        if (/iPad/i.test(ua)) return '📱 iPad';
        if (/Android/i.test(ua)) return '📱 Android';
        if (/Windows/i.test(ua)) return '💻 Windows PC';
        if (/Mac/i.test(ua)) return '💻 MacBook';
        if (/Linux/i.test(ua)) return '🖥️ Linux';
        return '🖥️ Device';
    }

    function formatSize(bytes) {
        if (bytes === 0) return '0 B';
        const units = ['B', 'KB', 'MB', 'GB', 'TB'];
        const i = Math.floor(Math.log(bytes) / Math.log(1024));
        return (bytes / Math.pow(1024, i)).toFixed(i > 0 ? 1 : 0) + ' ' + units[i];
    }

    function formatSpeed(bytesPerSecond) {
        if (bytesPerSecond === 0) return '0 B/s';
        const units = ['B/s', 'KB/s', 'MB/s', 'GB/s'];
        const i = Math.floor(Math.log(bytesPerSecond) / Math.log(1024));
        return (bytesPerSecond / Math.pow(1024, i)).toFixed(1) + ' ' + units[i];
    }

    function formatTime(date) {
        return new Date(date).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
    }

    function getFileIcon(mimeType) {
        if (!mimeType) return { icon: '📄', cls: 'other' };
        if (mimeType.startsWith('image/')) return { icon: '🖼️', cls: 'image' };
        if (mimeType.startsWith('video/')) return { icon: '🎬', cls: 'video' };
        if (mimeType.startsWith('audio/')) return { icon: '🎵', cls: 'audio' };
        if (mimeType.includes('pdf') || mimeType.includes('document') || mimeType.includes('text'))
            return { icon: '📄', cls: 'document' };
        if (mimeType.includes('zip') || mimeType.includes('rar') || mimeType.includes('tar') || mimeType.includes('7z'))
            return { icon: '📦', cls: 'archive' };
        return { icon: '📎', cls: 'other' };
    }

    // ========================================
    // DOM References
    // ========================================

    const $ = id => document.getElementById(id);

    const dom = {
        dropZone: $('drop-zone'),
        fileInput: $('file-input'),
        folderInput: $('folder-input'),
        selectFilesBtn: $('select-files-btn'),
        selectFolderBtn: $('select-folder-btn'),
        uploadProgress: $('upload-progress'),
        uploadProgressBar: $('upload-progress-bar'),
        uploadProgressText: $('upload-progress-text'),
        uploadProgressSize: $('upload-progress-size'),
        uploadSpeed: $('upload-speed'),
        filesGrid: $('files-grid'),
        emptyState: $('empty-state'),
        fileCount: $('file-count'),
        connectionStatus: $('connection-status'),
        qrBtn: $('qr-btn'),
        qrModal: $('qr-modal'),
        qrCode: $('qr-code'),
        connectionUrl: $('connection-url'),
        devicesBtn: $('devices-btn'),
        devicesPanel: $('devices-panel'),
        closeDevicesPanel: $('close-devices-panel'),
        devicesList: $('devices-list'),
        deviceCount: $('device-count'),
        toastContainer: $('toast-container'),
    };

    // ========================================
    // WebSocket
    // ========================================

    function connectWebSocket() {
        const protocol = location.protocol === 'https:' ? 'wss:' : 'ws:';
        const wsUrl = `${protocol}//${location.host}/ws?name=${encodeURIComponent(state.deviceName)}&id=${state.deviceId}`;

        state.ws = new WebSocket(wsUrl);

        state.ws.onopen = () => {
            state.connected = true;
            updateConnectionStatus(true);
            showToast('Connected to server', 'success');
        };

        state.ws.onmessage = (event) => {
            try {
                const msg = JSON.parse(event.data);
                handleWSMessage(msg);
            } catch (e) {
                console.error('Failed to parse WS message:', e);
            }
        };

        state.ws.onclose = () => {
            state.connected = false;
            updateConnectionStatus(false);
            // Reconnect after 2 seconds
            setTimeout(connectWebSocket, 2000);
        };

        state.ws.onerror = () => {
            state.connected = false;
            updateConnectionStatus(false);
        };
    }

    function handleWSMessage(msg) {
        switch (msg.type) {
            case 'devices':
                state.devices = msg.data || [];
                renderDevices();
                break;
            case 'new_file':
                loadFiles(); // Refresh file list
                showToast(`New file: ${msg.data.name}`, 'info');
                break;
            case 'file_deleted':
                loadFiles();
                break;
        }
    }

    function updateConnectionStatus(connected) {
        const dot = dom.connectionStatus.querySelector('.status-dot');
        const text = dom.connectionStatus.querySelector('.status-text');
        if (connected) {
            dot.classList.add('connected');
            text.textContent = 'Connected';
        } else {
            dot.classList.remove('connected');
            text.textContent = 'Reconnecting...';
        }
    }

    // ========================================
    // File Upload
    // ========================================

    const CHUNK_SIZE = 8 * 1024 * 1024; // 8MB chunks reduce HTTP overhead
    const MAX_CONCURRENT = 12; // 12 parallel connections to forcefully saturate Wi-Fi

    // Zero-latency async queue to saturate network perfectly without polling delays
    class XHRQueue {
        constructor(limit) {
            this.limit = limit;
            this.active = 0;
            this.queue = [];
        }

        enqueue(fn) {
            return new Promise((resolve, reject) => {
                this.queue.push({ fn, resolve, reject });
                this.next();
            });
        }

        next() {
            if (this.active >= this.limit || this.queue.length === 0) return;
            this.active++;
            const { fn, resolve, reject } = this.queue.shift();
            fn().then(resolve).catch(reject).finally(() => {
                this.active--;
                this.next();
            });
        }
    }

    const networkQueue = new XHRQueue(MAX_CONCURRENT);

    async function uploadFiles(fileList) {
        if (fileList.length === 0 || state.uploading) return;
        state.uploading = true;
        const files = Array.from(fileList);

        let totalSize = 0;
        for (const file of files) totalSize += file.size;

        dom.uploadProgress.style.display = 'block';
        dom.uploadProgressBar.style.width = '0%';
        dom.uploadProgressText.textContent = '0%';
        dom.uploadProgressSize.textContent = `0 B / ${formatSize(totalSize)}`;
        dom.uploadSpeed.textContent = 'Starting...';

        let startTime = Date.now();
        let totalLoaded = 0;
        let lastLoaded = 0;
        let lastTime = startTime;

        function updateProgress(bytesDelta) {
            totalLoaded += bytesDelta;
            const percent = Math.round((totalLoaded / totalSize) * 100);
            
            if (percent >= 100 && totalLoaded < totalSize) return;
            
            dom.uploadProgressBar.style.width = Math.min(percent, 100) + '%';
            dom.uploadProgressText.textContent = Math.min(percent, 100) + '%';
            dom.uploadProgressSize.textContent = `${formatSize(totalLoaded)} / ${formatSize(totalSize)}`;

            const now = Date.now();
            const timeDelta = (now - lastTime) / 1000;
            if (timeDelta >= 0.5) {
                const speed = (totalLoaded - lastLoaded) / timeDelta;
                dom.uploadSpeed.textContent = formatSpeed(speed);
                lastLoaded = totalLoaded;
                lastTime = now;
            }
        }

        try {
            // Queue all files simultaneously; the XHRQueue regulates the raw network traffic perfectly
            const promises = files.map(file => uploadFileOptimized(file, updateProgress));
            await Promise.all(promises);

            const elapsed = (Date.now() - startTime) / 1000;
            const avgSpeed = totalSize / elapsed;
            dom.uploadProgressBar.style.width = '100%';
            dom.uploadProgressText.textContent = '100%';
            dom.uploadSpeed.textContent = `Done • ${formatSpeed(avgSpeed)} avg`;

            setTimeout(() => { dom.uploadProgress.style.display = 'none'; }, 3000);
            showToast(`${files.length} file(s) uploaded • ${formatSize(totalSize)} • ${formatSpeed(avgSpeed)}`, 'success');
            loadFiles();
        } catch (e) {
            console.error('Upload error:', e);
            dom.uploadProgress.style.display = 'none';
            showToast('Upload failed due to network error.', 'error');
        } finally {
            state.uploading = false;
        }
    }

    async function uploadFileOptimized(file, onProgress) {
        const fileName = file.webkitRelativePath ? file.webkitRelativePath : file.name;

        // Skip chunks entirely for standard files (<16MB) directly via raw socket
        if (file.size <= 16 * 1024 * 1024) {
            await networkQueue.enqueue(() => 
                fetch('/api/upload_raw', {
                    method: 'POST',
                    headers: {
                        'X-File-Name': encodeURIComponent(fileName),
                        'X-Device-Name': encodeURIComponent(state.deviceName),
                        'X-File-Size': file.size.toString(),
                        'Content-Type': file.type || 'application/octet-stream'
                    },
                    body: file
                }).then(res => {
                    if (!res.ok) throw new Error("Upload raw failed");
                    onProgress(file.size);
                }).catch(() => {
                    throw new Error("Network error");
                })
            );
            return;
        }

        // Heavy-duty chunking for massive files
        const initRes = await fetch('/api/upload/init', {
            method: 'POST',
            headers: { 'X-File-Size': file.size.toString() }
        });
        if (!initRes.ok) throw new Error("Failed to init upload");
        const { id } = await initRes.json();

        const chunks = [];
        for (let offset = 0; offset < file.size; offset += CHUNK_SIZE) {
            chunks.push({ blob: file.slice(offset, offset + CHUNK_SIZE), offset });
        }
        
        // Push all chunks through the zero-latency global queue
        const chunkPromises = chunks.map(chunk => networkQueue.enqueue(() => 
            fetch('/api/upload/chunk', {
                method: 'POST',
                headers: {
                    'X-File-ID': id,
                    'X-Chunk-Offset': chunk.offset.toString()
                },
                body: chunk.blob
            }).then(res => {
                if (!res.ok) throw new Error("Chunk failed");
                onProgress(chunk.blob.size);
            }).catch(() => {
                throw new Error("Network error");
            })
        ));

        await Promise.all(chunkPromises);

        // Finalize metadata safely
        const finalRes = await fetch('/api/upload/finalize', {
            method: 'POST',
            headers: {
                'X-File-ID': id,
                'X-File-Name': encodeURIComponent(fileName),
                'X-Device-Name': encodeURIComponent(state.deviceName),
                'X-File-Size': file.size.toString(),
                'Content-Type': file.type || 'application/octet-stream'
            }
        });
        if (!finalRes.ok) throw new Error("Failed to finalize");
    }

    // ========================================
    // File Management
    // ========================================

    async function loadFiles() {
        try {
            const res = await fetch('/api/files');
            const files = await res.json();
            state.files = files.sort((a, b) => new Date(b.uploadedAt) - new Date(a.uploadedAt));
            renderFiles();
        } catch (e) {
            console.error('Failed to load files:', e);
        }
    }

    function renderFiles() {
        const count = state.files.length;
        dom.fileCount.textContent = `${count} file${count !== 1 ? 's' : ''}`;

        if (count === 0) {
            dom.filesGrid.innerHTML = '';
            dom.filesGrid.appendChild(createEmptyState());
            return;
        }

        dom.filesGrid.innerHTML = '';

        // Group files by root directory to cluster folders mathematically in the UI
        const groups = { root: [] };
        state.files.forEach(file => {
            if (file.name.includes('/')) {
                const folderName = file.name.split('/')[0];
                if (!groups[folderName]) {
                    groups[folderName] = { files: [], folderName, size: 0, uploadedAt: file.uploadedAt, uploader: file.uploader };
                }
                groups[folderName].files.push(file);
                groups[folderName].size += file.size;
                if (new Date(file.uploadedAt) > new Date(groups[folderName].uploadedAt)) {
                    groups[folderName].uploadedAt = file.uploadedAt;
                }
            } else {
                groups.root.push(file);
            }
        });

        // Render root files
        groups.root.forEach(file => {
            dom.filesGrid.appendChild(createFileCard(file));
        });

        // Render clustered folder cards
        Object.keys(groups).forEach(key => {
            if (key === 'root') return;
            dom.filesGrid.appendChild(createFolderCard(groups[key]));
        });
    }

    function createEmptyState() {
        const div = document.createElement('div');
        div.className = 'empty-state';
        div.id = 'empty-state';
        div.innerHTML = `
            <div class="empty-icon">📂</div>
            <h3>No files shared yet</h3>
            <p>Drop files above or click "Select Files" to start sharing</p>
        `;
        return div;
    }

    function createFileCard(file) {
        const { icon, cls } = getFileIcon(file.mimeType);
        const card = document.createElement('div');
        card.className = 'file-card';
        card.id = `file-${file.id}`;

        let previewHTML = '';
        if (file.mimeType && file.mimeType.startsWith('image/')) {
            previewHTML = `
                <div class="file-preview">
                    <img src="/api/download/${file.id}" alt="${file.name}" loading="lazy">
                </div>
            `;
        } else if (file.mimeType && file.mimeType.startsWith('video/')) {
            previewHTML = `
                <div class="file-preview">
                    <video src="/api/download/${file.id}" preload="metadata" muted></video>
                </div>
            `;
        }

        card.innerHTML = `
            <div class="file-card-header">
                <div class="file-icon ${cls}">${icon}</div>
                <div class="file-info">
                    <div class="file-name" title="${file.name}">${file.name}</div>
                    <div class="file-meta">
                        <span>${formatSize(file.size)}</span>
                        <span class="file-meta-dot"></span>
                        <span>${formatTime(file.uploadedAt)}</span>
                        <span class="file-meta-dot"></span>
                        <span>${file.uploader || 'Unknown'}</span>
                    </div>
                </div>
            </div>
            ${previewHTML}
            <div class="file-actions">
                <button class="btn btn-download" onclick="window.FlashTransfer.download('${file.id}', '${file.name.replace(/'/g, "\\'")}')">
                    <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>
                    Download
                </button>
                <button class="btn btn-delete" onclick="window.FlashTransfer.deleteFile('${file.id}')">
                    <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><polyline points="3 6 5 6 21 6"/><path d="M19 6v14a2 2 0 0 1-2 2H7a2 2 0 0 1-2-2V6m3 0V4a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v2"/></svg>
                    Delete
                </button>
            </div>
        `;
        return card;
    }

    function createFolderCard(folder) {
        const card = document.createElement('div');
        card.className = 'file-card';
        card.innerHTML = `
            <div class="file-card-header">
                <div class="file-icon application/x-zip-compressed">📦</div>
                <div class="file-info">
                    <div class="file-name" title="${folder.folderName}">${folder.folderName}/</div>
                    <div class="file-meta">
                        <span>${folder.files.length} items</span>
                        <span class="file-meta-dot"></span>
                        <span>${formatSize(folder.size)}</span>
                        <span class="file-meta-dot"></span>
                        <span>${formatTime(folder.uploadedAt)}</span>
                        <span class="file-meta-dot"></span>
                        <span>${folder.uploader || 'Unknown'}</span>
                    </div>
                </div>
            </div>
            <div class="file-actions">
                <button class="btn btn-download" onclick="window.FlashTransfer.downloadFolder('${folder.folderName.replace(/'/g, "\\'")}')">
                    <svg width="16" height="16" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><path d="M21 15v4a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2v-4"/><polyline points="7 10 12 15 17 10"/><line x1="12" y1="15" x2="12" y2="3"/></svg>
                    Download ZIP
                </button>
            </div>
        `;
        return card;
    }

    // ========================================
    // Download & Delete
    // ========================================

    function downloadFolder(folderName) {
        const a = document.createElement('a');
        a.href = `/api/download/folder?name=${encodeURIComponent(folderName)}`;
        a.download = folderName + '.zip';
        document.body.appendChild(a);
        a.click();
        document.body.removeChild(a);
        showToast(`Downloading folder: ${folderName}.zip`, 'info');
    }

    function downloadFile(id, name) {
        const a = document.createElement('a');
        a.href = `/api/download/${id}`;
        a.download = name;
        document.body.appendChild(a);
        a.click();
        document.body.removeChild(a);
        showToast(`Downloading: ${name}`, 'info');
    }

    async function deleteFile(id) {
        try {
            const res = await fetch(`/api/delete/${id}`, { method: 'DELETE' });
            if (res.ok) {
                showToast('File deleted', 'success');
                loadFiles();
            }
        } catch (e) {
            showToast('Failed to delete file', 'error');
        }
    }

    // ========================================
    // Devices
    // ========================================

    function renderDevices() {
        dom.deviceCount.textContent = state.devices.length;

        if (state.devices.length === 0) {
            dom.devicesList.innerHTML = `
                <div class="empty-state small">
                    <p>No other devices connected</p>
                </div>
            `;
            return;
        }

        dom.devicesList.innerHTML = '';
        state.devices.forEach(device => {
            const item = document.createElement('div');
            item.className = 'device-item';
            const initial = device.name.replace(/[^\w]/g, '').charAt(0).toUpperCase() || '?';
            item.innerHTML = `
                <div class="device-avatar">${initial}</div>
                <div>
                    <div class="device-name">${device.name}</div>
                    <div class="device-time">Connected ${formatTime(device.joinedAt)}</div>
                </div>
            `;
            dom.devicesList.appendChild(item);
        });
    }

    // ========================================
    // QR Code
    // ========================================

    async function generateQRCode() {
        const url = window.location.href;
        dom.connectionUrl.textContent = url;

        // Use QR code API (lightweight, no library needed)
        const qrUrl = `https://api.qrserver.com/v1/create-qr-code/?size=200x200&data=${encodeURIComponent(url)}&bgcolor=ffffff&color=6c5ce7`;
        dom.qrCode.innerHTML = `<img src="${qrUrl}" alt="QR Code" width="200" height="200">`;
    }

    // ========================================
    // Toast Notifications
    // ========================================

    function showToast(message, type = 'info') {
        const icons = {
            success: '✅',
            error: '❌',
            info: 'ℹ️',
        };

        const toast = document.createElement('div');
        toast.className = `toast ${type}`;
        toast.innerHTML = `
            <span class="toast-icon">${icons[type] || 'ℹ️'}</span>
            <span>${message}</span>
        `;

        dom.toastContainer.appendChild(toast);

        setTimeout(() => {
            toast.classList.add('leaving');
            setTimeout(() => toast.remove(), 300);
        }, 4000);
    }

    // ========================================
    // Event Listeners
    // ========================================

    function initEventListeners() {
        // Drag and drop
        dom.dropZone.addEventListener('dragover', (e) => {
            e.preventDefault();
            dom.dropZone.classList.add('drag-over');
        });

        dom.dropZone.addEventListener('dragleave', (e) => {
            e.preventDefault();
            // Only remove if leaving the drop zone itself
            if (!dom.dropZone.contains(e.relatedTarget)) {
                dom.dropZone.classList.remove('drag-over');
            }
        });

        dom.dropZone.addEventListener('drop', (e) => {
            e.preventDefault();
            dom.dropZone.classList.remove('drag-over');
            const files = e.dataTransfer.files;
            if (files.length > 0) {
                uploadFiles(files);
            }
        });

        // File input buttons
        dom.selectFilesBtn.addEventListener('click', (e) => {
            e.preventDefault();
            e.stopPropagation();
            dom.fileInput.value = '';
            dom.fileInput.click();
        });

        dom.selectFolderBtn.addEventListener('click', (e) => {
            e.preventDefault();
            e.stopPropagation();
            dom.folderInput.value = '';
            dom.folderInput.click();
        });

        dom.fileInput.addEventListener('change', () => {
            if (dom.fileInput.files.length > 0) {
                uploadFiles(dom.fileInput.files);
                dom.fileInput.value = '';
            }
        });

        dom.folderInput.addEventListener('change', () => {
            if (dom.folderInput.files.length > 0) {
                uploadFiles(dom.folderInput.files);
                dom.folderInput.value = '';
            }
        });

        // Click on drop zone (but not buttons or inputs)
        dom.dropZone.addEventListener('click', (e) => {
            // Skip if clicking a button, SVG inside button, or file input
            if (e.target.closest('.btn') || e.target.tagName === 'INPUT') return;
            if (e.target === dom.dropZone || e.target.closest('.drop-zone-content')) {
                dom.fileInput.click();
            }
        });

        // QR Modal
        dom.qrBtn.addEventListener('click', () => {
            generateQRCode();
            dom.qrModal.classList.add('active');
        });

        dom.qrModal.querySelectorAll('[data-close-modal]').forEach(el => {
            el.addEventListener('click', () => {
                dom.qrModal.classList.remove('active');
            });
        });

        // Devices Panel
        dom.devicesBtn.addEventListener('click', () => {
            dom.devicesPanel.classList.toggle('active');
        });

        dom.closeDevicesPanel.addEventListener('click', () => {
            dom.devicesPanel.classList.remove('active');
        });

        // Close panel on outside click
        document.addEventListener('click', (e) => {
            if (dom.devicesPanel.classList.contains('active') &&
                !dom.devicesPanel.contains(e.target) &&
                !dom.devicesBtn.contains(e.target)) {
                dom.devicesPanel.classList.remove('active');
            }
        });

        // Escape key closes modals/panels
        document.addEventListener('keydown', (e) => {
            if (e.key === 'Escape') {
                dom.qrModal.classList.remove('active');
                dom.devicesPanel.classList.remove('active');
            }
        });

        // Prevent default drag behavior on the whole page
        document.addEventListener('dragover', (e) => e.preventDefault());
        document.addEventListener('drop', (e) => e.preventDefault());
    }

    // ========================================
    // Public API (for onclick handlers in HTML)
    // ========================================

    window.FlashTransfer = {
        download: downloadFile,
        downloadFolder: downloadFolder,
        deleteFile: deleteFile,
        uploadFiles: uploadFiles,
    };

    // ========================================
    // Initialize
    // ========================================

    function init() {
        initEventListeners();
        connectWebSocket();
        loadFiles();
    }

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', init);
    } else {
        init();
    }
})();
