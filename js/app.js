/**
 * File Transfer App - App Module
 * Handles: PWA initialization, Service Worker registration
 */

(function() {
    'use strict';

    // ============================================================
    // PWA INSTALLATION
    // ============================================================

    let deferredPrompt = null;

    // Capture install prompt
    window.addEventListener('beforeinstallprompt', (e) => {
        e.preventDefault();
        deferredPrompt = e;
        console.log('[PWA] Install prompt captured');
        showInstallBanner();
    });

    // Handle app installed
    window.addEventListener('appinstalled', () => {
        console.log('[PWA] App installed successfully');
        deferredPrompt = null;
        hideInstallBanner();
        updatePWAStatus('App installed!');
    });

    function showInstallBanner() {
        // Could show an install button/banner here
        updatePWAStatus('Install available');
    }

    function hideInstallBanner() {
        updatePWAStatus('');
    }

    function updatePWAStatus(message) {
        const statusEl = document.getElementById('pwaStatus');
        if (statusEl) {
            statusEl.textContent = message;
        }
    }

    // ============================================================
    // SERVICE WORKER REGISTRATION
    // ============================================================

    async function registerServiceWorker() {
        if (!('serviceWorker' in navigator)) {
            console.log('[SW] Service Worker not supported');
            return;
        }

        try {
            // Use relative path with scope for subdirectory deployment
            const registration = await navigator.serviceWorker.register('./sw.js', {
                scope: './'
            });

            console.log('[SW] Service Worker registered with scope:', registration.scope);

            // Handle updates
            registration.addEventListener('updatefound', () => {
                const newWorker = registration.installing;
                console.log('[SW] Update found, installing...');

                newWorker.addEventListener('statechange', () => {
                    if (newWorker.state === 'installed' && navigator.serviceWorker.controller) {
                        console.log('[SW] New version available');
                        showUpdateNotification();
                    }
                });
            });

            // Check for updates periodically
            setInterval(() => {
                registration.update();
            }, 60000); // Check every minute

        } catch (error) {
            console.error('[SW] Registration failed:', error);
        }
    }

    function showUpdateNotification() {
        // Simple update notification
        const notification = document.createElement('div');
        notification.className = 'update-notification';
        notification.innerHTML = `
            <span>New version available!</span>
            <button onclick="location.reload()">Refresh</button>
        `;
        document.body.appendChild(notification);
    }

    // ============================================================
    // INITIALIZATION
    // ============================================================

    function init() {
        console.log('[App] File Transfer App initializing...');
        
        // Register service worker
        registerServiceWorker();

        // Check online status
        updateOnlineStatus();
        window.addEventListener('online', updateOnlineStatus);
        window.addEventListener('offline', updateOnlineStatus);

        console.log('[App] Initialization complete');
    }

    function updateOnlineStatus() {
        const isOnline = navigator.onLine;
        console.log(`[App] Network status: ${isOnline ? 'online' : 'offline'}`);
        
        if (!isOnline) {
            updatePWAStatus('Offline - Some features may be limited');
        }
    }

    // ============================================================
    // RUN ON DOM READY
    // ============================================================

    if (document.readyState === 'loading') {
        document.addEventListener('DOMContentLoaded', init);
    } else {
        init();
    }

})();
