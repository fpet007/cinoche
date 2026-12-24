/**
 * sw.js — Cinoche FR v4
 * =====================
 * Rôle : garder une copie de la page pour qu'elle s'ouvre même sans connexion.
 *
 *  • la page       : toujours la dernière version en ligne ; la copie ne sert que sans réseau
 *  • prédictions   : pareil (data/plex-upcoming.json)
 *  • affiches TMDB : gardées en mémoire, 300 au maximum
 *  • tout le reste : on n'y touche pas
 *
 * Avant (v3) : la copie s'affichait en premier, donc on voyait l'ancienne page
 * après chaque mise à jour, et une nouvelle copie des prédictions s'ajoutait à
 * chaque visite sans jamais être effacée.
 */

const VERSION     = 'v4.0.0';
const PAGES       = `cinoche-pages-${VERSION}`;
const IMAGES      = `cinoche-images-${VERSION}`;
const MAX_IMAGES  = 300;
const ATTENTE_MS  = 5000;   // réseau trop lent : on montre la copie

self.addEventListener('install', () => self.skipWaiting());

self.addEventListener('activate', (event) => {
  event.waitUntil((async () => {
    const vieux = (await caches.keys()).filter((k) => k.startsWith('cinoche-') && !k.endsWith(VERSION));
    await Promise.all(vieux.map((k) => caches.delete(k)));
    await self.clients.claim();
    // On arrive d'une ancienne version : l'onglet ouvert montre encore l'ancienne page, on le recharge une fois
    if (vieux.length) {
      const onglets = await self.clients.matchAll({ type: 'window' });
      onglets.forEach((o) => o.navigate(o.url).catch(() => {}));
    }
  })());
});

self.addEventListener('fetch', (event) => {
  const req = event.request;
  if (req.method !== 'GET') return;
  const url = new URL(req.url);

  if (url.hostname === 'image.tmdb.org') {
    event.respondWith(affiche(req));
  } else if (url.origin === self.location.origin) {
    event.respondWith(reseauDAbord(req, url));
  }
});

async function reseauDAbord(req, url) {
  const cache = await caches.open(PAGES);
  // Une seule copie par fichier : on ignore ce qui suit le « ? » ; « / » et « /index.html » sont la même page
  const cle = url.origin + url.pathname.replace(/\/index\.html$/, '/');
  const reseau = fetch(req).then((res) => {
    if (res.ok && !res.redirected) cache.put(cle, res.clone());
    return res;
  });
  reseau.catch(() => {});

  const copie = await cache.match(cle);
  if (!copie) return reseau;
  const tropLong = new Promise((ok) => setTimeout(() => ok(copie), ATTENTE_MS));
  return Promise.race([reseau.catch(() => copie), tropLong]);
}

async function affiche(req) {
  const cache = await caches.open(IMAGES);
  const copie = await cache.match(req);
  if (copie) return copie;
  const res = await fetch(req);
  if (res.ok || res.type === 'opaque') {
    await cache.put(req, res.clone()).catch(() => {});
    const cles = await cache.keys();
    await Promise.all(cles.slice(0, Math.max(0, cles.length - MAX_IMAGES)).map((k) => cache.delete(k)));
  }
  return res;
}
