/**
 * File Transfer App - Service Worker
 * Version: ftapp-cache-v1
 * 
 * Caches only static assets (HTML, CSS, JS, Icons)
 * NEVER caches WebRTC runtime data or transfer payloads
 */

const CACHE_NAME = 'ftapp-cache-v1';

// Static assets to cache - relative URLs only
const STATIC_ASSETS = [
    './',
    './index.html',
    './sender.html',
    './receiver.html',
    './manifest.json',
    './css/style.css',
    './js/app.js',
    './js/common.js',
    './js/sender.js',
    './js/receiver.js',
    './assets/icons/icon-192.svg',
    './assets/icons/icon-512.svg',
    './assets/images/logo.svg'
];

// External resources to cache
const EXTERNAL_ASSETS = [
    'https://unpkg.com/peerjs@1.5.2/dist/peerjs.min.js'
];

// Install event - cache static assets
self.addEventListener('install', (event) => {
    console.log('[SW] Installing service worker...');
    
    event.waitUntil(
        caches.open(CACHE_NAME)
            .then((cache) => {
                console.log('[SW] Caching static assets');
                
                // Cache local assets (allow failures for missing files)
                const localPromises = STATIC_ASSETS.map(url => {
                    return cache.add(url).catch(err => {
                        console.warn(`[SW] Failed to cache: ${url}`, err.message);
                    });
                });

                // Cache external assets
                const externalPromises = EXTERNAL_ASSETS.map(url => {
                    return fetch(url)
                        .then(response => {
                            if (response.ok) {
                                return cache.put(url, response);
                            }
                        })
                        .catch(err => {
                            console.warn(`[SW] Failed to cache external: ${url}`, err.message);
                        });
                });

                return Promise.all([...localPromises, ...externalPromises]);
            })
            .then(() => {
                console.log('[SW] Installation complete');
                return self.skipWaiting();
            })
    );
});

// Activate event - clean up old caches
self.addEventListener('activate', (event) => {
    console.log('[SW] Activating service worker...');
    
    event.waitUntil(
        caches.keys()
            .then((cacheNames) => {
                return Promise.all(
                    cacheNames.map((cacheName) => {
                        if (cacheName !== CACHE_NAME) {
                            console.log(`[SW] Deleting old cache: ${cacheName}`);
                            return caches.delete(cacheName);
                        }
                    })
                );
            })
            .then(() => {
                console.log('[SW] Activation complete');
                return self.clients.claim();
            })
    );
});

// Fetch event - serve from cache, fallback to network
self.addEventListener('fetch', (event) => {
    const url = new URL(event.request.url);
    
    // Skip non-GET requests
    if (event.request.method !== 'GET') {
        return;
    }

    // Skip WebRTC signaling server requests
    if (url.hostname.includes('peerjs') || 
        url.hostname.includes('webrtc') ||
        url.pathname.includes('/peerjs')) {
        return;
    }

    // Skip blob URLs (file downloads)
    if (url.protocol === 'blob:') {
        return;
    }

    // Skip chrome-extension and other non-http(s) protocols
    if (!url.protocol.startsWith('http')) {
        return;
    }

    // Cache-first strategy for static assets
    event.respondWith(
        caches.match(event.request)
            .then((cachedResponse) => {
                if (cachedResponse) {
                    // Return cached version
                    return cachedResponse;
                }

                // Fetch from network
                return fetch(event.request)
                    .then((networkResponse) => {
                        // Don't cache if not successful
                        if (!networkResponse || networkResponse.status !== 200) {
                            return networkResponse;
                        }

                        // Don't cache if not a static asset type
                        const contentType = networkResponse.headers.get('content-type') || '';
                        const isCacheable = 
                            contentType.includes('text/html') ||
                            contentType.includes('text/css') ||
                            contentType.includes('application/javascript') ||
                            contentType.includes('image/png') ||
                            contentType.includes('image/svg') ||
                            contentType.includes('application/json');

                        if (!isCacheable) {
                            return networkResponse;
                        }

                        // Clone and cache
                        const responseToCache = networkResponse.clone();
                        caches.open(CACHE_NAME)
                            .then((cache) => {
                                cache.put(event.request, responseToCache);
                            });

                        return networkResponse;
                    })
                    .catch((error) => {
                        console.error('[SW] Fetch failed:', error);
                        
                        // Return offline page for navigation requests
                        if (event.request.mode === 'navigate') {
                            return caches.match('./index.html');
                        }
                        
                        throw error;
                    });
            })
    );
});

// Handle messages from the main thread
self.addEventListener('message', (event) => {
    if (event.data && event.data.type === 'SKIP_WAITING') {
        self.skipWaiting();
    }

    if (event.data && event.data.type === 'GET_VERSION') {
        event.ports[0].postMessage({ version: CACHE_NAME });
    }
});

console.log('[SW] Service Worker loaded');
