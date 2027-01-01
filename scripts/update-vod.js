/**
 * update-vod.js — v9.0
 * =====================================================
 * Génère la liste des FILMS DE CINÉMA en VOD pour le mois en cours STRICT.
 * Plex FR — uniquement de vrais longs-métrages sortis en salle, avec un focus
 * blockbusters internationaux + films français + blockbusters VFQ.
 *
 * 🆕 NOUVEAUTÉS v9.0 (2 janv. 2027) :
 * ─────────────────────────────────────────────────────────────────────────────
 * ✅ cinoche.com (site québécois) : pour les films étrangers, il dit s'il existe
 *    une version québécoise (VFQ) et donne la date de VOD au Québec.
 *      - film avec version française + date dans le mois → ajouté, ou date corrigée
 *      - film seulement en anglais (même sous-titré) → retiré de la liste
 *      - VOD (achat, location) et plateformes (Netflix, Prime Video, Disney+...)
 *      - jamais les sorties DVD et Blu-ray
 *      - jamais les productions québécoises ; un film français de France qui sort
 *        directement sur une plateforme est ajouté (« Tempête », Prime Video)
 *    Si le site ne répond pas ou ne connaît pas le film, rien ne change.
 *
 * NOUVEAUTÉS v8.9 (1er janv. 2027) :
 * ─────────────────────────────────────────────────────────────────────────────
 * ✅ AlloCiné remis en marche : la date VOD est lue sur la fiche de chaque film
 *    (agenda ciné des semaines concernées → fiche → « Date de sortie VOD »).
 *    Elle remplace l'estimation à 120 jours pour les films français.
 *    Avant : « La Frappe » (ciné le 2 sept.) était estimée au 31 décembre, donc
 *    absente de janvier, alors qu'AlloCiné annonce le 5 janvier.
 * ✅ Petits films français peu connus de TMDB (« Billie Melody ») : gardés si
 *    AlloCiné donne leur date.
 * ✅ Film américain sans date : estimation décalée au mardi suivant (jour des
 *    sorties digitales). « Dune 3 » : 2 février au lieu du 30 janvier.
 * ✅ Disney Animation : 62 jours (le numéro du studio était faux, donc 45 jours).
 * ✅ overrides.json : avec "tmdb_id", le film est ajouté même s'il est filtré.
 *
 * NOUVEAUTÉS v8.8 (rappel) :
 * ─────────────────────────────────────────────────────────────────────────────
 * ✅ MaxBlizz : la date du DVD / Blu-ray n'est plus prise pour la date VOD
 *    (ex : Spider-Man, VOD le 6 octobre, était annoncé le 15 décembre = le DVD).
 * ✅ Sécurité : si TMDB ne répond pas ou si la liste est vide, l'ancien fichier
 *    est gardé et GitHub signale l'erreur (avant : une liste vide partait en ligne).
 * ✅ Les studios à délai court (Universal, DreamWorks, Apple, Amazon : 30-35 j)
 *    n'étaient jamais gardés : filtrés à tort comme « délai trop court ».
 * ✅ Films étrangers sortis au cinéma juste avant le mois en cours : maintenant scannés.
 * ✅ Film français : la date américaine ne compte que si elle arrive avant les 4 mois.
 * ✅ Une date officielle française ou un override n'est plus écrasé par MaxBlizz.
 * ✅ Recherche TMDB : le titre trouvé doit vraiment correspondre ; titres MaxBlizz mieux nettoyés.
 * ✅ BingeBase : lecture réparée (le site a changé). N'ajoute pas les petits films.
 * ✅ AlloCiné : mis en pause, ses deux pages VOD n'existent plus (erreur 404).
 *
 * NOUVEAUTÉS v8.6 (rappel) :
 * ─────────────────────────────────────────────────────────────────────────────
 * ✅ Fix regex de la liste MaxBlizz : elle n'acceptait que les slugs
 *    "-vod-release-date-revealed". MaxBlizz publie aussi des articles en
 *    "-digital-release-date-confirmed" (ex: "Fall 2: Deadpoint", VOD le
 *    6 octobre 2026), qui étaient ignorés AVANT même d'être téléchargés.
 *    Nouveau pattern : (vod|digital|streaming)-release-date-(revealed|confirmed|
 *    announced|set|update[sd]?).
 * ✅ Scraping de plusieurs pages de la liste MaxBlizz (page 1 → MAXBLIZZ_LIST_PAGES)
 *    pour ne pas rater les articles publiés plusieurs semaines avant la date VOD.
 * ✅ PARSER_VERSION MaxBlizz 2 → 3 : invalide la liste en cache pour prise en
 *    compte immédiate (sinon jusqu'à 12h d'attente).
 *
 * NOUVEAUTÉS v8.5 (rappel) :
 * ─────────────────────────────────────────────────────────────────────────────
 * ✅ Fix TITLE_JUNK_PREFIXES : nettoyage des préfixes possessifs franchise
 *    ("dcs-supergirl" → "supergirl" pour "DC's Supergirl", idem "marvels-",
 *    "disneys-", etc.).
 * ✅ tmdbSearchByTitle : seuils de fallback abaissés (3→2 et 4→3 tokens).
 *
 * NOUVEAUTÉS v8.4 (rappel) :
 * ─────────────────────────────────────────────────────────────────────────────
 * ✅ Fix parsing slug MaxBlizz (suffixes marketing) + relâchement du filtre
 *    "niche non-FR" pour les sources déjà curatées (MaxBlizz/BingeBase/AlloCiné).
 *
 * NOUVEAUTÉS v8.3 (rappel) :
 * ─────────────────────────────────────────────────────────────────────────────
 * ✅ Module BingeBase : scrape https://bingebase.com/releases/digital/<month>-<year>
 *    (calendrier officiel des sorties digitales du mois en cours).
 *
 * NOUVEAUTÉS v8.2 (rappel) :
 * ─────────────────────────────────────────────────────────────────────────────
 * ✅ Fenêtre FR de scan élargie : frEnd = monthStart - 85j (au lieu de -100j).
 *
 * 🔒 Toute la logique v8 est préservée (studios, tiers, AlloCiné, MaxBlizz,
 *    anti-QC, confiance, etc.). Aucun changement de format JSON de sortie.
 *
 * NOUVEAUTÉS v8 (rappel) :
 * ─────────────────────────────────────────────────────────────────────────────
 * ✅ Délais VOD par studio (mapping TMDB)
 * ✅ Système de tiers (blockbuster / mid / niche)
 * ✅ Filtre anti-production québécoise locale
 * ✅ Couche AlloCiné — Triangulation FR
 * ✅ Scoring de confiance par film
 * ✅ Overrides externes (data/overrides.json)
 *
 * Usage  : node updateVOD.js [--dry-run] [--verbose]
 * Cron   : 0 2 * * *
 */

'use strict';
const fs   = require('fs');
const path = require('path');

// ═══════════════════════════════════════════════════════════════════════════════
// CONFIG
// ═══════════════════════════════════════════════════════════════════════════════

const TMDB_API_KEY      = process.env.TMDB_API_KEY || '3fd2be6f0c70a2a598f084ddfb75487c';
const DATA_PATH         = path.join(__dirname, '../data/plex-upcoming.json');
const CACHE_PATH        = path.join(__dirname, '../data/.tmdb-cache.json');
const MAXBLIZZ_CACHE    = path.join(__dirname, '../data/.maxblizz-cache.json');
const ALLOCINE_CACHE    = path.join(__dirname, '../data/.allocine-cache.json');
const BINGEBASE_CACHE   = path.join(__dirname, '../data/.bingebase-cache.json');
const OVERRIDES_PATH    = path.join(__dirname, '../data/overrides.json');

// CLI flags
const ARGS = new Set(process.argv.slice(2));
const DRY_RUN = ARGS.has('--dry-run');
const VERBOSE = ARGS.has('--verbose');

// Délais VOD génériques (fallback)
const DELAYS = {
  FRENCH  : 120,   // Chronologie des médias FR — VOD à l'acte (4 mois)
  AMERICAN:  45,   // PVOD/TVOD international standard
};

// Cache TTLs
const CACHE_TTL_HOURS     = 24;
const MAXBLIZZ_TTL_HOURS  = 12;
// v9.0 : cinoche.com, versions québécoises des films étrangers. false = ne plus le lire.
const CINOCHE_ACTIF    = true;
const CINOCHE_PAUSE_MS = 600;
const ALLOCINE_TTL_HOURS  = 20;  // relu une fois par jour
const BINGEBASE_TTL_HOURS = 10;  // calendrier US officiel, assez stable
const API_DELAY_MS        = 130;
const MAX_PAGES_PER_ENDPOINT = 6;
const MIN_RUNTIME         = 40;

// 🆕 v8.6 : nombre de pages de la liste MaxBlizz à parcourir
const MAXBLIZZ_LIST_PAGES = 3;

// v8.9 : AlloCiné lu film par film (agenda ciné puis fiche). false = ne plus lire AlloCiné.
const ALLOCINE_ACTIF = true;
const ALLOCINE_PAUSE_MS = 300;             // pause entre deux pages, pour ne pas surcharger le site
const ALLOCINE_SEMAINES = [150, 88];       // sorties ciné lues : de 150 j avant le début du mois à 88 j avant la fin

// v8.8 : en dessous de ce nombre de films, la liste est jugée anormale et n'est pas publiée
const MIN_FILMS = 3;

// ─── Délais par studio (TMDB production_companies.id → jours) ─────────────────
// Sources : observation historique des fenêtres PVOD US 2022-2025 par studio.
// On prend toujours le MAX parmi les studios du film (le "lead" dicte la fenêtre).
const STUDIO_VOD_DELAYS = {
  // Disney empire — hold long pour pousser vers Disney+
  2     : 85,  // Walt Disney Pictures
  3     : 85,  // Pixar
  420   : 85,  // Marvel Studios
  7521  : 85,  // Lucasfilm
  127928: 75,  // 20th Century Studios
  43924 : 75,  // Searchlight Pictures
  6125  : 62,  // Walt Disney Animation Studios (Vaiana 2, Zootopie 2 : 62 jours)
  158526: 62,  // Walt Disney Animation Studios (2e fiche TMDB)
  // Warner Bros — fenêtre moyenne
  174   : 55,  // Warner Bros
  9993  : 55,  // DC Studios / DC Entertainment
  17    : 55,  // New Line Cinema
  1645  : 55,  // Warner Animation Group
  // Universal — fenêtre courte (deal AMC/Cinemark depuis 2020)
  33    : 35,  // Universal Pictures
  6704  : 35,  // Illumination
  10146 : 60,  // Focus Features (filiale Universal, fenêtre plus longue)
  21887 : 35,  // DreamWorks Animation (sous Universal)
  // Sony / Columbia
  5     : 45,  // Columbia Pictures
  34    : 45,  // Sony Pictures
  2251  : 45,  // Sony Pictures Animation
  77973 : 45,  // Sony Pictures Releasing
  // Paramount
  4     : 50,  // Paramount Pictures
  333   : 50,  // Orion Pictures
  // Lionsgate
  1632  : 45,
  35    : 45,  // Lionsgate Films
  // MGM (Amazon)
  21    : 55,
  // Indés premium (souvent hold long avant streaming)
  41077 : 75,  // A24
  61    : 60,  // Miramax
  491   : 60,  // United Artists
  // Apple / Amazon (théâtrales rares mais quand ça arrive : court)
  194232: 30,  // Apple Studios
  20580 : 30,  // Amazon Studios / MGM Amazon
};

// Seuils du système de tiers (scoring composite)
const TIER_THRESHOLDS = {
  BLOCKBUSTER_SCORE: 7,   // ≥ 7 points = blockbuster
  MID_SCORE        : 4,   // 4-6 points = mid-tier (A24, prestige, prestige indés)
                          // < 4 points = niche (jetable côté international)
};

// Genres TMDB exclus : Documentaire (99), Téléfilm (10770).
// ⚠️ Music (10402) retiré en v8.3 : un biopic musical comme "Michael" (2026) porte
// ce genre mais est bien un long-métrage de cinéma. Les vrais spectacles/concerts
// sont déjà filtrés par SPECTACLE_KEYWORDS (in concert, live at, world tour, etc.).
const EXCLUDED_GENRE_IDS = new Set([99, 10770]);

// Mots-clés titres : captation spectacle vivant / théâtre
const SPECTACLE_KEYWORDS = [
  'symphony', 'symphonie', 'philharmonic', 'philharmonique',
  ' opera', 'opera:', "l'opéra", 'opéra de paris', 'paris opera',
  'in concert', 'live at', 'live in', 'live from', 'en concert',
  ' tour ', 'world tour', 'la tournée',
  ' ballet', 'casse-noisette', 'nutcracker', 'der nussknacker',
  'récital', 'recital', 'metropolitan opera', 'royal opera',
  'gaming x symphony',
  'théâtre', 'theatre', 'pièce de', 'comédie française', 'captation',
  'molière', 'charbon dans les veines'
];

// Téléfilms policiers régionaux FR
const TELEFILM_TITLE_PATTERNS = [
  /^meurtres? à /i,
  /^crimes? à /i,
  /^disparition à /i,
  /^enquêtes? à /i,
  /^un (mystère|crime) à /i,
];

// Overrides par défaut (codés en dur, hérités v7). Le fichier externe peut les compléter.
const DEFAULT_OVERRIDES = {
  'project hail mary': { date: '2026-05-12', reason: 'film à fort potentiel, repoussé' },
  // v8.3 : biopic MJ — date officielle BingeBase/Lionsgate confirmée
  'michael'          : { date: '2026-06-09', reason: 'date officielle Lionsgate/Universal — 9 juin 2026' },
};

// ═══════════════════════════════════════════════════════════════════════════════
// HELPERS DE BASE
// ═══════════════════════════════════════════════════════════════════════════════

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const log = (...args) => console.log(...args);
const vlog = (...args) => { if (VERBOSE) console.log(...args); };

async function fetchWithRetry(url, retries = 3) {
  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      const res = await fetch(url);
      if (res.status === 429) { await sleep(2000 * attempt); continue; }
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return await res.json();
    } catch (err) {
      if (attempt === retries) throw err;
      await sleep(attempt * 600);
    }
  }
}

async function fetchTextWithRetry(url, retries = 3) {
  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      const res = await fetch(url, {
        headers: {
          'User-Agent': 'Mozilla/5.0 (compatible; CinocheFR-Bot/9.0; +https://cinochefr.xyz)',
          'Accept': 'text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8',
          'Accept-Language': 'fr-FR,fr;q=0.9,en;q=0.8',
        },
      });
      if (res.status === 429) { await sleep(2000 * attempt); continue; }
      if (!res.ok) throw new Error(`HTTP ${res.status}`);
      return await res.text();
    } catch (err) {
      if (attempt === retries) throw err;
      await sleep(attempt * 600);
    }
  }
}

async function fetchAllPages(baseUrl, maxPages = MAX_PAGES_PER_ENDPOINT) {
  const movies = [];
  for (let page = 1; page <= maxPages; page++) {
    const data = await fetchWithRetry(`${baseUrl}&page=${page}`);
    if (!data?.results?.length) break;
    movies.push(...data.results);
    if (page >= (data.total_pages || 1)) break;
    await sleep(API_DELAY_MS);
  }
  return movies;
}

// ═══════════════════════════════════════════════════════════════════════════════
// CACHES (TMDB / MaxBlizz / AlloCiné / BingeBase)
// ═══════════════════════════════════════════════════════════════════════════════

function loadJsonSafe(filepath, fallback = {}) {
  try { return JSON.parse(fs.readFileSync(filepath, 'utf8')); }
  catch { return fallback; }
}

function saveJsonAtomic(filepath, data) {
  try {
    fs.mkdirSync(path.dirname(filepath), { recursive: true });
    const tmp = filepath + '.tmp';
    fs.writeFileSync(tmp, JSON.stringify(data), 'utf8');
    fs.renameSync(tmp, filepath);
    return true;
  } catch (err) {
    console.warn(`  ⚠️  Sauvegarde de ${path.basename(filepath)} échouée : ${err.message}`);
    return false;
  }
}

const loadCache             = () => loadJsonSafe(CACHE_PATH, {});
const saveCache             = (c) => saveJsonAtomic(CACHE_PATH, c);
const loadMaxblizzCache     = () => loadJsonSafe(MAXBLIZZ_CACHE, {});
const saveMaxblizzCache     = (c) => saveJsonAtomic(MAXBLIZZ_CACHE, c);
const loadAllocineCache     = () => loadJsonSafe(ALLOCINE_CACHE, {});
const saveAllocineCache     = (c) => saveJsonAtomic(ALLOCINE_CACHE, c);
const loadBingebaseCache    = () => loadJsonSafe(BINGEBASE_CACHE, {});
const saveBingebaseCache    = (c) => saveJsonAtomic(BINGEBASE_CACHE, c);

function isCacheEntryFresh(entry, ttlHours = CACHE_TTL_HOURS) {
  if (!entry?._cachedAt) return false;
  const ageHours = (Date.now() - entry._cachedAt) / 3600000;
  return ageHours < ttlHours;
}

function loadOverrides() {
  const fileOverrides = loadJsonSafe(OVERRIDES_PATH, {});
  // Normalise les clés du fichier pour matcher le lookup (qui utilise normalizeTitle)
  const normalizedFile = {};
  for (const [key, val] of Object.entries(fileOverrides)) {
    normalizedFile[normalizeTitle(key)] = val;
  }
  // Merge : les overrides du fichier ont priorité sur les défauts
  return { ...DEFAULT_OVERRIDES, ...normalizedFile };
}

// ═══════════════════════════════════════════════════════════════════════════════
// HELPERS MÉTIER
// ═══════════════════════════════════════════════════════════════════════════════

function isFrenchProduction(details) {
  const hasFRCountry = details.production_countries?.some((c) => c.iso_3166_1 === 'FR') ?? false;
  const hasFROrigin  = details.origin_country?.includes('FR') ?? false;
  const isFrLang     = details.original_language === 'fr';
  const score = (hasFRCountry ? 1 : 0) + (hasFROrigin ? 1 : 0) + (isFrLang ? 1 : 0);
  return score >= 2;
}

function hasExcludedGenre(details) {
  return details.genres?.some((g) => EXCLUDED_GENRE_IDS.has(g.id)) ?? false;
}

function isSpectacle(details) {
  const titles = [details.title, details.original_title]
    .filter(Boolean)
    .map((t) => t.toLowerCase());
  return titles.some((t) => SPECTACLE_KEYWORDS.some((kw) => t.includes(kw)));
}

function isTelefilmByTitle(details) {
  return TELEFILM_TITLE_PATTERNS.some((rx) => rx.test(details.title || ''));
}

function isGhostEntry(details) {
  const noGenres = !details.genres || details.genres.length === 0;
  const noVotes  = (details.vote_count ?? 0) === 0 && (details.vote_average ?? 0) === 0;
  const noPoster = !details.poster_path;
  const badTitle = /^untitled$|^sans titre$|^\s*$/i.test(details.title || '');
  const score = (noGenres ? 1 : 0) + (noVotes ? 1 : 0) + (noPoster ? 1 : 0) + (badTitle ? 2 : 0);
  return score >= 2;
}

function isTooShort(details) {
  const runtime = details.runtime;
  if (!runtime || runtime === 0) return false;
  return runtime < MIN_RUNTIME;
}

function hasTheatricalReleaseFR(releaseDates) {
  const fr = releaseDates?.results?.find((r) => r.iso_3166_1 === 'FR');
  if (!fr) return false;
  return fr.release_dates.some((rd) => rd.type === 3 || rd.type === 2);
}

function getTheatricalDateFR(releaseDates) {
  const fr = releaseDates?.results?.find((r) => r.iso_3166_1 === 'FR');
  if (!fr) return null;
  const theatrical = fr.release_dates
    .filter((rd) => rd.type === 3 || rd.type === 2)
    .map((rd) => new Date(rd.release_date))
    .filter((d) => !isNaN(d))
    .sort((a, b) => a - b)[0];
  return theatrical ?? null;
}

function getOfficialDigitalDate(releaseDates) {
  for (const region of ['FR', 'US']) {
    const entry = releaseDates?.results?.find((r) => r.iso_3166_1 === region);
    if (!entry) continue;
    const digital = entry.release_dates
      .filter((rd) => rd.type === 4)
      .map((rd) => new Date(rd.release_date))
      .filter((d) => !isNaN(d))
      .sort((a, b) => a - b)[0];
    if (digital) return { date: digital, region };
  }
  return null;
}

// ─── Anti-prod québécoise locale ──────────────────────────────────────────────
/**
 * Détecte une production québécoise locale qu'on veut filtrer.
 * Critères : pays = CA, langue originale = fr, PAS de coproduction FR/US/UK,
 * et faible portée (budget OU popularité faibles).
 */
function isQuebecLocalProduction(details) {
  const countries = details.production_countries?.map((c) => c.iso_3166_1) || [];
  const isCanadian   = countries.includes('CA');
  if (!isCanadian) return false;

  const isFrenchLang = details.original_language === 'fr';
  if (!isFrenchLang) return false;

  // Coproduction internationale "noble" : on garde
  const hasIntlCoprod = countries.some((c) => ['FR', 'US', 'GB', 'BE', 'DE', 'IT', 'ES'].includes(c));
  if (hasIntlCoprod) return false;

  // Faible portée = prod locale Québec
  const lowBudget   = (details.budget ?? 0) < 5_000_000;
  const lowReach    = (details.popularity ?? 0) < 8;
  const fewVotes    = (details.vote_count ?? 0) < 100;

  return lowBudget && (lowReach || fewVotes);
}

// ─── Système de tiers ─────────────────────────────────────────────────────────
function classifyTier(details) {
  const budget     = details.budget     ?? 0;
  const popularity = details.popularity ?? 0;
  const voteCount  = details.vote_count ?? 0;
  const revenue    = details.revenue    ?? 0;

  const budgetScore =
    budget >= 80_000_000 ? 3 :
    budget >= 30_000_000 ? 2 :
    budget >= 10_000_000 ? 1 : 0;

  const popScore =
    popularity >= 100 ? 3 :
    popularity >= 30  ? 2 :
    popularity >= 10  ? 1 : 0;

  const voteScore =
    voteCount >= 2000 ? 3 :
    voteCount >= 500  ? 2 :
    voteCount >= 100  ? 1 : 0;

  const revScore =
    revenue >= 200_000_000 ? 2 :
    revenue >= 50_000_000  ? 1 : 0;

  const score = budgetScore + popScore + voteScore + revScore;

  let tier;
  if (score >= TIER_THRESHOLDS.BLOCKBUSTER_SCORE) tier = 'blockbuster';
  else if (score >= TIER_THRESHOLDS.MID_SCORE)    tier = 'mid';
  else                                            tier = 'niche';

  return { tier, score, breakdown: { budgetScore, popScore, voteScore, revScore } };
}

// v8.9 : les sorties digitales américaines tombent presque toujours un mardi
function mardiSuivant(date) {
  const d = new Date(date);
  d.setDate(d.getDate() + ((2 - d.getDay() + 7) % 7));
  return d;
}

// ─── Prédiction VOD avec mapping studio ───────────────────────────────────────
function predictVODDate(cinemaDate, details, isFrench) {
  if (isFrench) {
    const vod = new Date(cinemaDate);
    vod.setDate(vod.getDate() + DELAYS.FRENCH);
    return { date: vod, delay: DELAYS.FRENCH, method: 'fr-chronologie' };
  }

  const studios = details.production_companies || [];
  const studioDelays = studios
    .map((s) => ({ id: s.id, name: s.name, delay: STUDIO_VOD_DELAYS[s.id] }))
    .filter((s) => s.delay !== undefined);

  if (studioDelays.length > 0) {
    const lead = studioDelays.sort((a, b) => b.delay - a.delay)[0];
    const vod = new Date(cinemaDate);
    vod.setDate(vod.getDate() + lead.delay);
    return {
      date     : mardiSuivant(vod),
      delay    : lead.delay,
      method   : 'studio-mapped',
      leadStudio: lead.name,
    };
  }

  const vod = new Date(cinemaDate);
  vod.setDate(vod.getDate() + DELAYS.AMERICAN);
  return { date: mardiSuivant(vod), delay: DELAYS.AMERICAN, method: 'us-generic' };
}

// ─── Scoring de confiance ─────────────────────────────────────────────────────
function computeConfidence({ source, crossConfirmedBy }) {
  const sources = [...new Set([source, ...(crossConfirmedBy || [])])];
  const set = new Set(sources);

  // 1. Override manuel
  if (source === 'override-manuel') {
    return { level: 'override', score: 1.0, sources };
  }

  // 2. Officielle TMDB FR
  if (source === 'officielle-fr') {
    return {
      level: set.has('allocine') ? 'very-high' : 'high',
      score: set.has('allocine') ? 0.98 : 0.95,
      sources,
    };
  }

  // 3. Officielle TMDB US
  if (source === 'officielle-us') {
    if (set.has('allocine'))   return { level: 'very-high', score: 0.93, sources };
    if (set.has('bingebase'))  return { level: 'very-high', score: 0.91, sources };
    if (set.has('maxblizz'))   return { level: 'high',      score: 0.88, sources };
    return                         { level: 'high',      score: 0.82, sources };
  }

  // 4. MaxBlizz
  if (source === 'maxblizz') {
    if (set.has('allocine'))      return { level: 'very-high', score: 0.92, sources };
    if (set.has('bingebase'))     return { level: 'very-high', score: 0.90, sources };
    if (set.has('studio-mapped')) return { level: 'high',      score: 0.78, sources };
    return                             { level: 'medium',    score: 0.70, sources };
  }

  // 4b. BingeBase
  if (source === 'bingebase') {
    if (set.has('allocine'))      return { level: 'very-high', score: 0.91, sources };
    if (set.has('maxblizz'))      return { level: 'very-high', score: 0.90, sources };
    if (set.has('studio-mapped')) return { level: 'high',      score: 0.77, sources };
    return                             { level: 'medium',    score: 0.72, sources };
  }

  // 5. AlloCiné seul, ou date corrigée par AlloCiné (v8.8 : tombait avant en « low »)
  if (source === 'allocine' || source === 'officielle-allocine') {
    return { level: 'high', score: 0.80, sources };
  }

  // 5b. Date de VOD au Québec (cinoche.com)
  if (source === 'cinoche') {
    return { level: set.size > 1 ? 'very-high' : 'high', score: set.size > 1 ? 0.90 : 0.80, sources };
  }

  // 6. Prédite avec mapping studio
  if (source === 'studio-mapped') {
    if (set.has('allocine'))   return { level: 'medium', score: 0.75, sources };
    if (set.has('bingebase'))  return { level: 'medium', score: 0.74, sources };
    if (set.has('maxblizz'))   return { level: 'medium', score: 0.72, sources };
    return                          { level: 'medium', score: 0.62, sources };
  }

  // 7. Prédite générique
  return { level: 'low', score: 0.45, sources };
}

// ─── Normalisation titre ──────────────────────────────────────────────────────
function normalizeTitle(s) {
  if (!s) return '';
  return s
    .toLowerCase()
    .normalize('NFD').replace(/[\u0300-\u036f]/g, '')
    .replace(/['’]/g, '')
    .replace(/[^a-z0-9]+/g, ' ')
    .trim()
    .replace(/^the |^le |^la |^les |^l /, '');
}

function formatDateFR(date) {
  return date.toLocaleDateString('fr-FR', { day: 'numeric', month: 'long', year: 'numeric' });
}

function ymd(date) {
  return date.toISOString().split('T')[0];
}

// ═══════════════════════════════════════════════════════════════════════════════
// FENÊTRES & ENDPOINTS TMDB
// ═══════════════════════════════════════════════════════════════════════════════

function computeTargetWindow(now = new Date()) {
  const monthStart = new Date(now.getFullYear(), now.getMonth(), 1);
  const monthEnd   = new Date(now.getFullYear(), now.getMonth() + 1, 0, 23, 59, 59);
  return { monthStart, monthEnd, windowEnd: monthEnd };
}

function buildScanEndpoints(monthStart, windowEnd) {
  // v8.2 : fenêtre FR ajustée pour capter les sorties tardives du mois
  // qui auraient leur VOD à 120j tomber dans le mois cible.
  const frStart = new Date(windowEnd);
  frStart.setMonth(frStart.getMonth() - 6); frStart.setDate(frStart.getDate() - 15);
  const frEnd   = new Date(monthStart); frEnd.setDate(frEnd.getDate() - 85);

  const intlStart = new Date(windowEnd);
  intlStart.setMonth(intlStart.getMonth() - 4);
  // v8.8 : 30 j (délai le plus court) avant la FIN du mois, pas avant le début
  const intlEnd   = new Date(windowEnd); intlEnd.setDate(intlEnd.getDate() - 30);

  const base = `https://api.themoviedb.org/3/discover/movie?api_key=${TMDB_API_KEY}&language=fr-FR&include_adult=false`;
  return [
    { name: 'FR/origin/popular',
      url: `${base}&with_origin_country=FR&primary_release_date.gte=${ymd(frStart)}&primary_release_date.lte=${ymd(frEnd)}&sort_by=popularity.desc` },
    { name: 'FR/origin/quality',
      url: `${base}&with_origin_country=FR&primary_release_date.gte=${ymd(frStart)}&primary_release_date.lte=${ymd(frEnd)}&sort_by=vote_average.desc&vote_count.gte=10` },
    { name: 'FR/lang+region',
      url: `${base}&with_original_language=fr&region=FR&with_release_type=2|3&primary_release_date.gte=${ymd(frStart)}&primary_release_date.lte=${ymd(frEnd)}&sort_by=popularity.desc` },
    { name: 'FR/origin/recent',
      url: `${base}&with_origin_country=FR&primary_release_date.gte=${ymd(frStart)}&primary_release_date.lte=${ymd(frEnd)}&sort_by=primary_release_date.desc` },
    { name: 'FR/theatrical-net',
      url: `${base}&region=FR&with_release_type=3&primary_release_date.gte=${ymd(frStart)}&primary_release_date.lte=${ymd(frEnd)}&sort_by=popularity.desc` },
    { name: 'INTL/popular',
      url: `${base}&region=FR&with_release_type=3&primary_release_date.gte=${ymd(intlStart)}&primary_release_date.lte=${ymd(intlEnd)}&sort_by=popularity.desc` },
    { name: 'INTL/quality',
      url: `${base}&region=FR&with_release_type=3&primary_release_date.gte=${ymd(intlStart)}&primary_release_date.lte=${ymd(intlEnd)}&sort_by=vote_average.desc&vote_count.gte=40` },
    { name: 'INTL/fresh',
      url: `${base}&region=FR&with_release_type=3&primary_release_date.gte=${ymd(intlStart)}&primary_release_date.lte=${ymd(intlEnd)}&sort_by=primary_release_date.desc` },
  ];
}

// ═══════════════════════════════════════════════════════════════════════════════
// DÉTAILS FILM (TMDB avec cache)
// ═══════════════════════════════════════════════════════════════════════════════

async function fetchMovieDetails(movieId, cache) {
  const key = String(movieId);
  if (cache[key] && isCacheEntryFresh(cache[key])) {
    return cache[key].data;
  }
  const url = `https://api.themoviedb.org/3/movie/${movieId}?api_key=${TMDB_API_KEY}&language=fr-FR&append_to_response=release_dates`;
  const data = await fetchWithRetry(url);
  cache[key] = { _cachedAt: Date.now(), data };
  return data;
}

// ─── Nettoyage des titres MaxBlizz ────────────────────────────────────────────
// MaxBlizz insère parfois des mots marketing dans ses URLs
// (ex: ".../masters-of-the-universe-coming-to-vod-release-date-revealed/").
// On coupe ces suffixes connus avant de chercher sur TMDB.
const TITLE_JUNK_SUFFIXES = [
  /\b(?:vod|digital|streaming)\s*$/i, // v8.8 : « violent-night-2-vod-digital-release-date »
  /\bcoming to\b.*$/i,
  /\bis (?:here|out|coming)\b.*$/i,
  /\bhits? (?:digital|vod|streaming|theaters?)\b.*$/i,
  /\bheads? to\b.*$/i,
  /\barrives? (?:on|to|in)?\b.*$/i,
  /\bgets? an?\b.*$/i,
  /\bout now\b.*$/i,
  /\bavailable now\b.*$/i,
  /\bset for\b.*$/i,
];

// v8.5 : nettoyage des PRÉFIXES possessifs franchise
// ("dcs-supergirl" → "supergirl" pour "DC's Supergirl", etc.).
const TITLE_JUNK_PREFIXES = [
  /^dcs\s+/i,
  /^marvels\s+/i,
  /^disneys\s+/i,
  /^pixars\s+/i,
  /^illuminations\s+/i,
  /^a24s\s+/i,
];

function cleanScrapedTitle(rawTitle) {
  let t = rawTitle.trim();
  for (const pattern of TITLE_JUNK_SUFFIXES) {
    const cleaned = t.replace(pattern, '').trim();
    if (cleaned) t = cleaned; // ne jamais vider complètement le titre
  }
  for (const pattern of TITLE_JUNK_PREFIXES) {
    const cleaned = t.replace(pattern, '').trim();
    if (cleaned) t = cleaned;
  }
  return t;
}

async function tmdbSearchByTitle(title, year = null) {
  const tokens = title.split(/\s+/).filter(Boolean);
  const candidates = [title];
  // v8.5 : seuils abaissés (3→2 et 4→3) — défense en profondeur.
  if (tokens.length >= 2 && tokens[0].length >= 3) candidates.push(tokens.slice(1).join(' '));
  if (tokens.length >= 3 && tokens[1].length >= 3) candidates.push(tokens.slice(2).join(' '));

  for (const query of candidates) {
    let url = `https://api.themoviedb.org/3/search/movie?api_key=${TMDB_API_KEY}&language=fr-FR&include_adult=false&query=${encodeURIComponent(query)}`;
    if (year) url += `&year=${year}`;
    let data;
    try { data = await fetchWithRetry(url); } catch { continue; }

    const results = data?.results || [];
    if (!results.length) continue;

    // v8.8 : le titre trouvé doit correspondre. Titre entier : tous les mots cherchés
    // doivent y être. Titre raccourci : il doit être identique.
    const wanted   = normalizeTitle(query);
    const titlesOf = (r) => [normalizeTitle(r.title), normalizeTitle(r.original_title)];
    const isExact  = (r) => titlesOf(r).includes(wanted);
    const hasWords = (r) => titlesOf(r).some((t) => wanted.split(' ').every((w) => t.split(' ').includes(w)));

    const ranked = results
      .filter((r) => {
        const y = r.release_date ? parseInt(r.release_date.slice(0, 4), 10) : 0;
        return y >= 2024 && (r.vote_count ?? 0) >= 1 && (isExact(r) || (query === title && hasWords(r)));
      })
      .sort((a, b) => (isExact(b) - isExact(a)) || ((b.popularity ?? 0) - (a.popularity ?? 0)));

    if (ranked.length > 0) return ranked[0];
  }
  return null;
}

// ═══════════════════════════════════════════════════════════════════════════════
// MODULE MAXBLIZZ (scrape + extraction date VOD US)
// ═══════════════════════════════════════════════════════════════════════════════

/**
 * 🔧 FIX v8.6 : MaxBlizz varie le format de ses slugs d'articles VOD :
 *   "<titre>-vod-release-date-revealed"
 *   "<titre>-digital-release-date-confirmed"   ← ex: Fall 2: Deadpoint
 *   "<titre>-digital-release-date-revealed"
 *   "<titre>-vod-release-date-confirmed", etc.
 * L'ancien regex n'acceptait que la 1re forme : les autres articles étaient
 * ignorés avant même d'être téléchargés. Le "+?" non-gourmand évite d'avaler
 * un mot-clé (vod/digital) dans le titre.
 */
function buildMaxblizzLinkRegex() {
  return /href="(https:\/\/maxblizz\.com\/([a-z0-9-]+?)-(?:vod|digital|streaming)-release-date(?:-(?:revealed|confirmed|announced|set|update[sd]?))?\/?)"/gi;
}

function buildMaxblizzListUrls() {
  const urls = ['https://maxblizz.com/dvd-and-vod-release-dates/'];
  for (let p = 2; p <= MAXBLIZZ_LIST_PAGES; p++) {
    urls.push(`https://maxblizz.com/dvd-and-vod-release-dates/page/${p}/`);
  }
  return urls;
}

async function fetchMaxblizzReleases() {
  const PARSER_VERSION = 7; // v8.8 : ne confond plus DVD et VOD → invalide le cache
  const cache = loadMaxblizzCache();
  const cacheValid = cache._parserVersion === PARSER_VERSION;
  // Les articles déjà fetchés restent réutilisables même après changement de
  // parser de liste (la clé est l'URL, l'extraction de date n'a pas changé).
  const articleCache = cache.articles || {};
  const listFresh = cacheValid && cache._listCachedAt
    && (Date.now() - cache._listCachedAt) / 3600000 < MAXBLIZZ_TTL_HOURS;

  if (listFresh && Array.isArray(cache.releases)) {
    log(`  💾 MaxBlizz : cache valide (${cache.releases.length} entrées)`);
    return cache.releases.map((r) => ({ ...r, date: new Date(r.date) }));
  }

  if (!cacheValid && cache._parserVersion !== undefined) {
    log(`  🔄 MaxBlizz : invalidation cache (parser v${cache._parserVersion} → v${PARSER_VERSION})`);
  }

  log(`  🌐 MaxBlizz : scraping en cours...`);
  const releases = [];

  try {
    // ── Collecte des liens sur plusieurs pages de la liste ──────────────────
    const articles = new Map();
    const listUrls = buildMaxblizzListUrls();
    let listPagesOk = 0;
    for (const listUrl of listUrls) {
      try {
        if (listPagesOk > 0) await sleep(400);
        const listHtml = await fetchTextWithRetry(listUrl, 2);
        listPagesOk++;
        const linkRegex = buildMaxblizzLinkRegex();
        let m, foundOnPage = 0;
        while ((m = linkRegex.exec(listHtml)) !== null) {
          if (!articles.has(m[1])) { articles.set(m[1], m[2]); foundOnPage++; }
        }
        vlog(`     ${listUrl} → ${foundOnPage} nouveaux articles`);
      } catch (err) {
        // La page 1 est indispensable ; les suivantes sont un bonus
        if (listPagesOk === 0) throw err;
        vlog(`     ⚠️  ${listUrl} échoué : ${err.message}`);
      }
    }
    log(`     ${articles.size} articles VOD trouvés sur ${listPagesOk} page(s) de liste`);

    let fromCache = 0, fetched = 0, skipped = 0;
    const newArticleCache = {};
    const monthPattern = '(January|February|March|April|May|June|July|August|September|October|November|December)';
    const datePart = `${monthPattern}\\s+(\\d{1,2}),?\\s+(\\d{4})`;

    for (const [url, slug] of articles) {
      let articleData;
      const cached = articleCache[url];
      const cachedFresh = cached && cached._v === 3 && !cached.error && (Date.now() - cached._cachedAt) / 3600000 < 24 * 7; // v8.7 : _v=2 invalide les anciennes dates mal extraites ; les erreurs ne restent plus en cache 7 j

      if (cachedFresh) {
        articleData = { ...cached, slug };
        fromCache++;
      } else {
        try {
          await sleep(250);
          const html = await fetchTextWithRetry(url, 2);
          const strongDateRegex = new RegExp(
            `(?:<strong>|\\*\\*)\\s*${datePart}\\s*(?:</strong>|\\*\\*)`, 'gi'
          );
          const contextDateRegex = new RegExp(
            `(?:starting|available\\s+(?:on|to)|rent\\s+(?:on|it)|buy\\s+(?:on|it)|arrives?\\s+on|arriving\\s+on|release\\s+date\\s+(?:is|will\\s+be))\\s+(?:<strong>|\\*\\*)?\\s*${datePart}`,
            'gi'
          );
          const body = html.length > 3000 ? html.slice(2000) : html;
          const candidates = [];
          let dm;
          // v8.7 : on ignore les dates en gras qui décrivent la sortie EN SALLE
          // (ex: "released in the United States by Paramount on **November 13, 2026**"),
          // sinon la date de sortie cinéma (la plus ancienne) écrase la date VOD.
          const THEATRICAL_CTX = /theat|released|premiere|box office|opened|grossed/i;
          // v8.8 : date d'un DVD / Blu-ray = la dernière chose citée dans la phrase est un disque
          const isPhysical = (before) => {
            const phrase = before.replace(/<[^>]*>/g, ' ').split(/[.!?]\s/).pop();
            const disc = Math.max(...['dvd', 'blu-ray', '4k ultra hd', 'steelbook'].map((w) => phrase.toLowerCase().lastIndexOf(w)));
            const vod  = Math.max(...['digital', 'vod', 'streaming', 'rent', 'on demand'].map((w) => phrase.toLowerCase().lastIndexOf(w)));
            return disc > vod;
          };
          while ((dm = strongDateRegex.exec(body)) !== null) {
            const before = body.slice(Math.max(0, dm.index - 160), dm.index);
            if (THEATRICAL_CTX.test(before) || isPhysical(before)) continue;
            candidates.push({ src: 'strong', idx: dm.index, date: new Date(`${dm[1]} ${dm[2]}, ${dm[3]} 12:00:00 UTC`) });
          }
          while ((dm = contextDateRegex.exec(body)) !== null) {
            if (isPhysical(body.slice(Math.max(0, dm.index - 160), dm.index + dm[0].indexOf(dm[1])))) continue;
            candidates.push({ src: 'context', date: new Date(`${dm[1]} ${dm[2]}, ${dm[3]} 12:00:00 UTC`) });
          }
          const valid = candidates.filter((c) =>
            !isNaN(c.date) &&
            // v8.8 : une vieille date VOD reste valable (avant, passée 60 j, elle laissait sa place à celle du DVD)
            c.date.getTime() >= Date.now() - 730 * 86400000 &&
            c.date.getTime() <= Date.now() + 730 * 86400000
          );
          let chosenDate = null;
          const strongs  = valid.filter((c) => c.src === 'strong');
          const contexts = valid.filter((c) => c.src === 'context');
          // v8.7 : le contexte VOD explicite ("starting/available on …") prime sur le gras brut
          if (contexts.length > 0)      chosenDate = contexts.sort((a, b) => a.date - b.date)[0].date;
          else if (strongs.length > 0)  chosenDate = strongs.sort((a, b) => a.idx - b.idx)[0].date;
          articleData = { _cachedAt: Date.now(), _v: 3, date: chosenDate ? chosenDate.toISOString() : null, slug };
          fetched++;
        } catch (err) {
          articleData = { _cachedAt: Date.now(), date: null, slug, error: err.message };
        }
      }

      newArticleCache[url] = articleData;
      if (!articleData.date) { skipped++; continue; }
      const date = new Date(articleData.date);
      if (isNaN(date)) { skipped++; continue; }
      const title = cleanScrapedTitle(slug.replace(/-/g, ' ')); // anti-pollution marketing
      releases.push({ slug, title, date, url });
    }

    log(`     ✓ ${releases.length} films extraits (${fromCache} cache, ${fetched} fetchés, ${skipped} sans date)`);
    saveMaxblizzCache({
      _parserVersion: PARSER_VERSION,
      _listCachedAt : Date.now(),
      articles      : newArticleCache,
      releases      : releases.map((r) => ({ ...r, date: r.date.toISOString() })),
    });
  } catch (err) {
    console.warn(`  ⚠️  MaxBlizz scraping a échoué : ${err.message} — on continue sans.`);
  }
  return releases;
}

// ═══════════════════════════════════════════════════════════════════════════════
// MODULE ALLOCINE — Triangulation FR
// ═══════════════════════════════════════════════════════════════════════════════

const ALLOCINE = 'https://www.allocine.fr';

function decoderHtml(t) {
  return t.replace(/&#x([0-9a-f]+);/gi, (_, n) => String.fromCodePoint(parseInt(n, 16)))
    .replace(/&#(\d+);/g, (_, n) => String.fromCodePoint(+n))
    .replace(/&(amp|quot|apos|nbsp|lt|gt);/g, (_, n) => ({ amp: '&', quot: '"', apos: "'", nbsp: ' ', lt: '<', gt: '>' }[n]))
    .replace(/\s+/g, ' ').trim();
}

// Les mercredis dont les films peuvent arriver en VOD pendant le mois
function semainesAllocine(monthStart, monthEnd) {
  const d = new Date(monthStart); d.setDate(d.getDate() - ALLOCINE_SEMAINES[0]);
  d.setDate(d.getDate() + ((3 - d.getDay() + 7) % 7));
  const fin = new Date(monthEnd); fin.setDate(fin.getDate() - ALLOCINE_SEMAINES[1]);
  const liste = [];
  for (; d <= fin; d.setDate(d.getDate() + 7)) {
    liste.push(`${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, '0')}-${String(d.getDate()).padStart(2, '0')}`);
  }
  return liste;
}

// Page « agenda » d'une semaine → [{ id, title }], sans les documentaires ni les spectacles filmés
function lireAgendaAllocine(html) {
  const films = new Map();
  const rx = /<a[^>]*class="[^"]*meta-title-link[^"]*"[^>]*href="\/film\/fichefilm_gen_cfilm=(\d+)\.html"[^>]*>([^<]+)<\/a>([\s\S]{0,1500})/g;
  for (const m of html.matchAll(rx)) {
    const infos = m[3].split('meta-body-direction')[0];
    if (/>(Documentaire|Concert|Opéra|Ballet|Spectacle|Divers|Evénement|Événement)</i.test(infos)) continue;
    if (!films.has(m[1])) films.set(m[1], { id: m[1], title: decoderHtml(m[2]) });
  }
  return [...films.values()];
}

// Fiche d'un film → date VOD annoncée (ou null)
function lireFicheAllocine(html) {
  const texte = html.replace(/<(script|style)[\s\S]*?<\/\1>/gi, ' ').replace(/<[^>]+>/g, ' ').replace(/\s+/g, ' ');
  const m = texte.match(/Date de sortie VOD\s+(\d{2})\/(\d{2})\/(\d{4})/);
  return m ? new Date(Date.UTC(+m[3], +m[2] - 1, +m[1], 12)) : null;
}

async function fetchAllocineReleases(monthStart, monthEnd) {
  const PARSER_VERSION = 2;
  const mois  = ymd(new Date(monthStart.getTime() + 43200000));
  const cache = loadAllocineCache();
  if (cache._parserVersion === PARSER_VERSION && cache.mois === mois && cache.releases?.length
      && isCacheEntryFresh(cache, ALLOCINE_TTL_HOURS)) {
    log(`  💾 AlloCiné : cache valide (${cache.releases.length} dates)`);
    return cache.releases.map((r) => ({ ...r, date: new Date(r.date) }));
  }

  const semaines = semainesAllocine(monthStart, monthEnd);
  log(`  🌐 AlloCiné : sorties ciné du ${semaines[0]} au ${semaines[semaines.length - 1]}...`);
  const releases = [];
  const vus = new Set();
  let pages = 0, rates = 0;

  for (const semaine of semaines) {
    let films = [];
    try {
      films = lireAgendaAllocine(await fetchTextWithRetry(`${ALLOCINE}/film/agenda/sem-${semaine}/`, 2));
    } catch (err) { rates++; console.warn(`     ⚠️  agenda ${semaine} : ${err.message}`); }
    await sleep(ALLOCINE_PAUSE_MS);

    for (const f of films) {
      if (vus.has(f.id)) continue;
      vus.add(f.id);
      // AlloCiné refuse tout : on n'insiste pas, l'estimation habituelle prend le relais
      if (rates >= 8 && rates > pages) { console.warn('     ⚠️  AlloCiné ne répond pas bien : on continue sans.'); return releases; }
      try {
        const date = lireFicheAllocine(await fetchTextWithRetry(`${ALLOCINE}/film/fichefilm_gen_cfilm=${f.id}.html`, 2));
        pages++;
        if (date) releases.push({ title: f.title, date, cine: semaine });
      } catch (err) { rates++; vlog(`     ⚠️  ${f.title} : ${err.message}`); }
      await sleep(ALLOCINE_PAUSE_MS);
    }
  }

  log(`     ✓ ${pages} fiches lues, ${releases.length} avec une date VOD${rates ? `, ${rates} échecs` : ''}`);
  if (releases.length) saveAllocineCache({ _parserVersion: PARSER_VERSION, _cachedAt: Date.now(), mois, releases });
  return releases;
}

// Le titre doit être identique ET la sortie ciné française tomber la même semaine (à 3 semaines près)
async function tmdbPourAllocine(ac, cache) {
  let data;
  try {
    data = await fetchWithRetry(`https://api.themoviedb.org/3/search/movie?api_key=${TMDB_API_KEY}&language=fr-FR&include_adult=false&query=${encodeURIComponent(ac.title)}`);
  } catch { return null; }
  const voulu = normalizeTitle(ac.title);
  const memes = (data?.results || []).filter((r) => [r.title, r.original_title].some((t) => normalizeTitle(t) === voulu)).slice(0, 5);
  for (const r of memes) {
    try {
      const details = await fetchMovieDetails(r.id, cache);
      await sleep(API_DELAY_MS);
      const cine = getTheatricalDateFR(details.release_dates);
      if (cine && Math.abs(cine - new Date(ac.cine)) / 86400000 <= 21) return { hit: r, details };
    } catch { /* fiche illisible : on passe à la suivante */ }
  }
  return null;
}

// Déjà sorti en digital aux États-Unis ou au Canada avant ce mois-ci (donc déjà passé en VFQ)
function dejaEnDigital(details, monthStart) {
  return (details.release_dates?.results || [])
    .filter((r) => ['US', 'CA', 'FR'].includes(r.iso_3166_1))
    .some((r) => r.release_dates.some((rd) => rd.type === 4 && new Date(rd.release_date) < monthStart));
}

async function enrichWithAllocine({ finalResults, monthStart, monthEnd, cache }) {
  log('\n  📡  Dates VOD AlloCiné :');
  const allocineReleases = await fetchAllocineReleases(monthStart, monthEnd);
  let confirmed = 0, added = 0, corrected = 0, removed = 0, skipped = 0;

  for (const ac of allocineReleases) {
    const key      = normalizeTitle(ac.title);
    const dansMois = ac.date >= monthStart && ac.date <= monthEnd;
    const existing = finalResults.find((r) => normalizeTitle(r.title) === key || normalizeTitle(r.original_title) === key);

    if (existing) {
      if (existing.source === 'override-manuel') continue;   // la correction manuelle passe avant tout
      const estimee = existing.source === 'prédite' || existing.source === 'studio-mapped';
      if (!existing.is_french && !dansMois) continue;         // la VOD américaine arrive avant la française
      if (!dansMois) {
        if (!estimee) continue;
        finalResults.splice(finalResults.indexOf(existing), 1);
        removed++;
        log(`     ➖ "${existing.title}" : AlloCiné annonce le ${formatDateFR(ac.date)}, hors du mois`);
        continue;
      }
      existing._crossConfirmedBy = [...new Set([...(existing._crossConfirmedBy || []), 'allocine'])];
      if (!estimee) { confirmed++; continue; }
      const oldDate = existing.plex_release;
      existing.plex_release = formatDateFR(ac.date);
      existing._sortDate    = ac.date.getTime();
      existing.source       = 'officielle-allocine';
      if (oldDate === existing.plex_release) { confirmed++; vlog(`     ✓ "${existing.title}" confirmé le ${oldDate}`); }
      else { corrected++; log(`     ↻ "${existing.title}" : ${oldDate} → ${existing.plex_release}`); }
      continue;
    }

    if (!dansMois) { skipped++; continue; }
    const trouve = await tmdbPourAllocine(ac, cache);
    await sleep(API_DELAY_MS);
    if (!trouve) { log(`     ✗ "${ac.title}" (${formatDateFR(ac.date)}) : pas trouvé sur TMDB`); skipped++; continue; }

    const { hit, details } = trouve;
    if (finalResults.some((r) => r.tmdb_id === hit.id)) { skipped++; continue; }
    if (hasExcludedGenre(details) || isTelefilmByTitle(details) || isSpectacle(details) || isTooShort(details) || isQuebecLocalProduction(details)) { skipped++; continue; }

    const isFrench = isFrenchProduction(details);
    const tierInfo = classifyTier(details);
    if (!isFrench && dejaEnDigital(details, monthStart)) { vlog(`     · "${ac.title}" déjà sorti en digital aux États-Unis`); skipped++; continue; }
    if (!isFrench && tierInfo.tier === 'niche') { vlog(`     🚫 "${ac.title}" (${formatDateFR(ac.date)}) : petit film étranger`); skipped++; continue; }

    finalResults.push(ficheFilm(details, ac.date, 'allocine'));
    log(`     ➕ ${details.title} → ${formatDateFR(ac.date)}`);
    added++;
  }

  log(`     📊 ${confirmed} confirmées, ${corrected} corrigées, ${added} ajoutés, ${removed} retirés, ${skipped} ignorés`);
  return { confirmed, added, corrected };
}

// Une ligne de la liste finale à partir d'une fiche TMDB
function ficheFilm(details, date, source) {
  const cinemaDate = getTheatricalDateFR(details.release_dates) ?? (details.release_date ? new Date(details.release_date) : null);
  const tierInfo   = classifyTier(details);
  return {
    title          : details.title,
    plex_release   : formatDateFR(date),
    tmdb_id        : details.id,
    poster_path    : details.poster_path,
    original_title : details.original_title,
    cinema_date    : cinemaDate ? formatDateFR(cinemaDate) : null,
    vote_average   : Math.round((details.vote_average ?? 0) * 10) / 10,
    vote_count     : details.vote_count ?? 0,
    genres         : (details.genres || []).map((g) => g.name),
    is_french      : isFrenchProduction(details),
    source,
    _tier          : tierInfo.tier,
    _tierScore     : tierInfo.score,
    _leadStudio    : null,
    _sortDate      : date.getTime(),
    _popularity    : details.popularity ?? 0,
    _crossConfirmedBy: [],
  };
}

// ═══════════════════════════════════════════════════════════════════════════════
// MODULE CINOCHE.COM — versions québécoises (VFQ) et dates de VOD au Québec
// ═══════════════════════════════════════════════════════════════════════════════
const CINOCHE = 'https://www.cinoche.com';

// Les pages du site contiennent leurs données dans un tableau où chaque valeur
// renvoie à une autre par son numéro : on les remet à plat.
function donneesCinoche(html) {
  const m = html.match(/<script[^>]*id="__NUXT_DATA__"[^>]*>([\s\S]*?)<\/script>/);
  return m ? JSON.parse(m[1]) : null;
}
function lireValeur(d, i, profondeur = 0) {
  const x = Number.isInteger(i) && i >= 0 && i < d.length ? d[i] : null;
  if (x === null || typeof x !== 'object' || profondeur > 6) return x;
  if (Array.isArray(x)) {
    if (/^(Shallow)?(Reactive|Ref)$/.test(x[0])) return lireValeur(d, x[1], profondeur);
    return x.map((v) => lireValeur(d, v, profondeur + 1));
  }
  return Object.fromEntries(Object.entries(x).map(([k, v]) => [k, lireValeur(d, v, profondeur + 1)]));
}

// Fiche d'un film → ce qui nous intéresse, ou null si la page n'existe pas
async function ficheCinoche(slug) {
  let html;
  try { html = await fetchTextWithRetry(`${CINOCHE}/films/${slug}`, 2); }
  catch (err) { if (/HTTP 404/.test(err.message)) return null; throw err; }
  finally { await sleep(CINOCHE_PAUSE_MS); }
  const d = donneesCinoche(html);
  const brut = d?.find((x) => x && typeof x === 'object' && !Array.isArray(x) && 'releases' in x && 'versions' in x && 'countries' in x);
  if (!brut) return null;
  const lire = (k) => lireValeur(d, brut[k]);
  const versions = (lire('versions') || []).filter(Boolean);
  const abrege   = (v) => v.type?.abbreviation || '';
  const vf       = versions.filter((v) => abrege(v) === 'v.f.');
  // « online » = VOD et plateformes. Les DVD et Blu-ray (« physical ») ne sont jamais lus.
  const enLigne = (lire('releases') || [])
    .filter((r) => (r.types || []).some((t) => t.channel === 'online'))
    .map((r) => ({ date: new Date(`${r.release_date}T12:00:00Z`), noms: (r.broadcasters || []).map((b) => b.name).filter(Boolean) }))
    .filter((r) => !isNaN(r.date)).sort((a, b) => a.date - b.date);
  const premiere   = enLigne[0];
  const plateforme = premiere?.noms.length && !premiere.noms.some((n) => /vid[ée]o sur demande/i.test(n)) ? premiere.noms.join(', ') : null;
  return {
    titre       : lire('original_title') || '',
    titres      : [lire('original_title'), ...versions.map((v) => v.title)].map(normalizeTitle),
    annee       : lire('release_year'),
    imdb        : lire('imdb_id'),
    versions    : versions.map(abrege).filter(Boolean),
    enFrancais  : versions.some((v) => abrege(v) === 'v.o.f.'),   // tourné en français
    vf          : vf.length > 0,
    vfq         : vf.some((v) => v.dubbing_country?.iso_code === 'CAN'),
    vod         : premiere?.date || null,                         // 1re date en ligne, tous modes confondus
    plateforme,                                                   // « Netflix »... si le film n'est que là
    deFrance    : (lire('countries') || []).some((c) => c.iso_code === 'FRA'),
  };
}

async function enrichWithCinoche({ finalResults, monthStart, monthEnd, cache }) {
  log('\n  📡  Versions québécoises (cinoche.com) :');
  const moisVoulu = `${monthStart.getFullYear()}-${String(monthStart.getMonth() + 1).padStart(2, '0')}`;

  // 1. Le calendrier des sorties numériques du mois
  const html = await fetchTextWithRetry(`${CINOCHE}/films/numerique`, 2);
  const d = donneesCinoche(html);
  if (!d) throw new Error('page illisible');
  const slugs = html.includes(`movies-digital-${moisVoulu}`)
    ? [...new Set(d.filter((x) => x && typeof x === 'object' && !Array.isArray(x) && 'original_title' in x && 'slug' in x).map((x) => d[x.slug]))].filter((x) => typeof x === 'string')
    : [];
  const fiches = [];
  for (const slug of slugs) { const f = await ficheCinoche(slug); if (f) fiches.push(f); }
  log(`     ✓ ${fiches.length} sorties numériques lues pour ${moisVoulu}`);

  let confirmes = 0, corriges = 0, ajoutes = 0, retires = 0;
  const retirer = (film, pourquoi) => {
    finalResults.splice(finalResults.indexOf(film), 1);
    retires++;
    log(`     ➖ "${film.title}" : ${pourquoi}`);
  };

  // 2. Les films étrangers déjà dans la liste : ont-ils une version française au Québec ?
  for (const film of finalResults.filter((f) => !f.is_french && f.source !== 'override-manuel')) {
    const noms  = [film.title, film.original_title].map(normalizeTitle);
    const annee = new Date(film._sortDate).getFullYear();
    const lui   = (f) => f && Math.abs(annee - f.annee) <= 1 && f.titres.some((t) => noms.includes(t));
    let f = fiches.find(lui);
    const adresse = (film.original_title || film.title).toLowerCase().normalize('NFD').replace(/[\u0300-\u036f'’]/g, '').replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '');
    for (const essai of f ? [] : [adresse, `${adresse}-1`]) { const x = await ficheCinoche(essai); if (lui(x)) { f = x; break; } }
    if (!f) { log(`     ? "${film.title}" : pas trouvé sur cinoche.com, laissé tel quel`); continue; }

    if (!f.vf && !f.enFrancais) { retirer(film, `seulement en anglais au Québec (${f.versions.join(', ')})`); continue; }
    film.version_fr = f.vfq ? 'VFQ' : 'VF';
    if (f.plateforme) film.plateforme = f.plateforme;
    if (!f.vod) { vlog(`     · "${film.title}" : version française trouvée, pas encore de date`); continue; }
    if (f.vod < monthStart || f.vod > monthEnd) { retirer(film, `VOD au Québec le ${formatDateFR(f.vod)}, hors du mois`); continue; }
    film._crossConfirmedBy = [...new Set([...(film._crossConfirmedBy || []), 'cinoche'])];
    if (film.plex_release === formatDateFR(f.vod)) { confirmes++; log(`     ✓ "${film.title}" confirmé le ${film.plex_release}${f.vfq ? ' (VFQ)' : ''}`); continue; }
    log(`     ↻ "${film.title}" : ${film.plex_release} → ${formatDateFR(f.vod)}`);
    film.plex_release = formatDateFR(f.vod);
    film._sortDate    = f.vod.getTime();
    film.source       = 'cinoche';
    corriges++;
  }

  // 3. Les films du calendrier qui manquent
  for (const f of fiches) {
    const francaisDeFrance = f.enFrancais && f.deFrance && f.plateforme;   // les autres films français viennent d'AlloCiné
    if (!(f.enFrancais ? francaisDeFrance : f.vf) || !f.vod || f.vod < monthStart || f.vod > monthEnd || !f.imdb) continue;
    let details;
    try {
      const trouve = (await fetchWithRetry(`https://api.themoviedb.org/3/find/tt${String(f.imdb).padStart(7, '0')}?api_key=${TMDB_API_KEY}&external_source=imdb_id`))?.movie_results?.[0];
      if (!trouve) { log(`     ✗ "${f.titre}" : pas trouvé sur TMDB`); continue; }
      if (finalResults.some((x) => x.tmdb_id === trouve.id)) continue;
      details = await fetchMovieDetails(trouve.id, cache);
      await sleep(API_DELAY_MS);
    } catch { continue; }
    if (hasExcludedGenre(details) || isTelefilmByTitle(details) || isSpectacle(details) || isTooShort(details)
        || isQuebecLocalProduction(details)) continue;
    finalResults.push({
      ...ficheFilm(details, f.vod, 'cinoche'),
      ...(f.enFrancais ? {} : { version_fr: f.vfq ? 'VFQ' : 'VF' }),
      ...(f.plateforme ? { plateforme: f.plateforme } : {}),
    });
    ajoutes++;
    log(`     ➕ ${details.title} → ${formatDateFR(f.vod)} (${f.enFrancais ? 'film français' : f.vfq ? 'VFQ' : 'VF'}${f.plateforme ? `, ${f.plateforme}` : ''})`);
  }
  log(`     📊 ${confirmes} confirmés, ${corriges} corrigés, ${ajoutes} ajoutés, ${retires} retirés`);
}

// v8.9 : films ajoutés à la main dans overrides.json grâce à leur "tmdb_id"
async function ajouterOverrides({ finalResults, monthStart, monthEnd, cache, overrides }) {
  for (const [titre, o] of Object.entries(overrides)) {
    const date = new Date(`${o.date}T12:00:00Z`);
    if (!o.tmdb_id || isNaN(date) || date < monthStart || date > monthEnd) continue;
    if (finalResults.some((r) => r.tmdb_id === o.tmdb_id)) continue;
    try {
      finalResults.push(ficheFilm(await fetchMovieDetails(o.tmdb_id, cache), date, 'override-manuel'));
      log(`     ★ Ajouté à la main : ${titre} → ${formatDateFR(date)}`);
    } catch (err) { console.warn(`     ⚠️  "${titre}" : fiche TMDB ${o.tmdb_id} illisible (${err.message})`); }
  }
}

// ═══════════════════════════════════════════════════════════════════════════════
// MODULE BINGEBASE — Calendrier digital US officiel
// ═══════════════════════════════════════════════════════════════════════════════

const BB_MONTH_SLUGS = [
  'january','february','march','april','may','june',
  'july','august','september','october','november','december',
];

const BB_MONTH_NUMS = {
  january: 0, february: 1, march: 2,    april: 3,
  may: 4,     june: 5,     july: 6,     august: 7,
  september: 8, october: 9, november: 10, december: 11,
};

function buildBingebaseUrl(date = new Date()) {
  const slug = `${BB_MONTH_SLUGS[date.getMonth()]}-${date.getFullYear()}`;
  return `https://bingebase.com/releases/digital/${slug}`;
}

/**
 * Lit la page BingeBase (v8.8 : nouvelle présentation du site) :
 *   <h2 class="rc-date">Tuesday, 1 December 2026<span…>   (le jour)
 *   <a aria-label="Street Fighter" href="/movies/street-fighter-2026">   (chaque film de ce jour)
 */
function parseBingebaseHtml(html) {
  const items = [];
  const seen  = new Set();
  const decode = (t) => t.replace(/<[^>]*>/g, ' ').replace(/&amp;/g, '&').replace(/&#0?39;|&#x27;|&rsquo;/g, "'").replace(/&quot;/g, '"').replace(/\s+/g, ' ').trim();

  const blocks = html.split(/<h2[^>]*class="[^"]*rc-date[^"]*"[^>]*>/).slice(1);
  for (const block of blocks) {
    const d = /^\s*\w+,\s+(\d{1,2})\s+(\w+)\s+(\d{4})/.exec(block);
    const month = d ? BB_MONTH_NUMS[d[2].toLowerCase()] : undefined;
    if (month === undefined) continue;
    const date = new Date(Date.UTC(+d[3], month, +d[1], 12, 0, 0));

    for (const [tag] of block.matchAll(/<a\s[^>]*href="\/movies\/[^>]*>/g)) {
      const slug  = /href="\/movies\/([a-z0-9-]+)"/.exec(tag)?.[1];
      const title = decode(/aria-label="([^"]+)"/.exec(tag)?.[1] || '');
      if (!slug || !title || seen.has(slug)) continue;
      seen.add(slug);
      const year = /-(20\d{2})(?:-\d+)?$/.exec(slug)?.[1];
      items.push({ title, year: year ? +year : null, date });
    }
  }
  return items;
}

async function fetchBingebaseReleases(targetDate = new Date()) {
  const PARSER_VERSION = 2;
  const cache = loadBingebaseCache();
  const pageUrl = buildBingebaseUrl(targetDate);

  const cacheValid = cache._parserVersion === PARSER_VERSION
    && cache._pageUrl === pageUrl;
  const fresh = cacheValid && cache._cachedAt
    && (Date.now() - cache._cachedAt) / 3600000 < BINGEBASE_TTL_HOURS;

  if (fresh && Array.isArray(cache.releases)) {
    log(`  💾 BingeBase : cache valide (${cache.releases.length} entrées — ${pageUrl})`);
    return cache.releases.map((r) => ({ ...r, date: new Date(r.date) }));
  }

  if (!cacheValid && cache._parserVersion !== undefined) {
    log(`  🔄 BingeBase : invalidation cache (parser v${cache._parserVersion} → v${PARSER_VERSION} ou URL changée)`);
  }

  log(`  🌐 BingeBase : scraping ${pageUrl} ...`);
  const releases = [];

  try {
    const html = await fetchTextWithRetry(pageUrl, 3);
    const items = parseBingebaseHtml(html);
    if (!items.length) console.warn('  ⚠️  BingeBase : page lue mais aucun film trouvé, le site a peut-être encore changé.');
    vlog(`     ${items.length} entrées parsées depuis BingeBase`);

    const seen = new Set();
    for (const it of items) {
      if (!it.title || !it.date || isNaN(it.date)) continue;
      const key = it.title.toLowerCase();
      if (seen.has(key)) continue;
      seen.add(key);
      releases.push({ title: it.title, year: it.year, date: it.date, url: pageUrl });
    }

    log(`     ✓ ${releases.length} films extraits depuis BingeBase`);
    saveBingebaseCache({
      _parserVersion: PARSER_VERSION,
      _pageUrl      : pageUrl,
      _cachedAt     : Date.now(),
      releases      : releases.map((r) => ({ ...r, date: r.date.toISOString() })),
    });
  } catch (err) {
    console.warn(`  ⚠️  BingeBase scraping a échoué : ${err.message} — on continue sans.`);
  }

  return releases;
}

async function enrichWithBingebase({ finalResults, monthStart, monthEnd, cache }) {
  log('\n  📡  Enrichissement BingeBase :');
  const bbReleases = await fetchBingebaseReleases(monthStart);
  if (bbReleases.length === 0) {
    log('     (aucune donnée BingeBase — on saute)');
    return { confirmed: 0, added: 0, corrected: 0 };
  }

  const existingIds    = new Set(finalResults.map((m) => m.tmdb_id));
  const existingByTitle = new Map();
  for (const r of finalResults) {
    existingByTitle.set(normalizeTitle(r.title), r);
    if (r.original_title) existingByTitle.set(normalizeTitle(r.original_title), r);
  }

  let confirmed = 0, added = 0, corrected = 0, skipped = 0, dropQc = 0, dropNiche = 0;

  for (const bb of bbReleases) {
    if (bb.date < monthStart || bb.date > monthEnd) { skipped++; continue; }

    const key      = normalizeTitle(bb.title);
    const existing = existingByTitle.get(key);

    if (existing) {
      existing._crossConfirmedBy = existing._crossConfirmedBy || [];
      if (!existing._crossConfirmedBy.includes('bingebase')) {
        existing._crossConfirmedBy.push('bingebase');
        confirmed++;

        const diffDays = Math.abs(existing._sortDate - bb.date.getTime()) / 86400000;
        if (
          diffDays > 3 &&
          (existing.source === 'studio-mapped' || existing.source === 'prédite') &&
          !(existing.is_french && bb.date.getTime() > existing._sortDate) // v8.8 : date US, pas pour un film français
        ) {
          const oldDate = existing.plex_release;
          existing.plex_release = formatDateFR(bb.date);
          existing._sortDate    = bb.date.getTime();
          existing.source       = 'bingebase';
          corrected++;
          log(`     ↻ "${existing.title}" : ${oldDate} → ${formatDateFR(bb.date)} (BingeBase prime)`);
        } else {
          vlog(`     ✓ Confirmation "${existing.title}" → ${formatDateFR(bb.date)} (BingeBase)`);
        }
      }
      continue;
    }

    const tmdbHit = await tmdbSearchByTitle(bb.title, bb.year);
    await sleep(API_DELAY_MS);
    if (!tmdbHit) {
      vlog(`     ✗ TMDB sans match pour "${bb.title}"`);
      skipped++;
      continue;
    }

    if (existingIds.has(tmdbHit.id)) {
      const existingById = finalResults.find((m) => m.tmdb_id === tmdbHit.id);
      existingById._crossConfirmedBy = existingById._crossConfirmedBy || [];
      if (!existingById._crossConfirmedBy.includes('bingebase')) {
        existingById._crossConfirmedBy.push('bingebase');
        confirmed++;
        vlog(`     ✓ Confirmation ID "${existingById.title}" → ${formatDateFR(bb.date)} (BingeBase)`);
      }
      continue;
    }

    let details;
    try {
      details = await fetchMovieDetails(tmdbHit.id, cache);
      await sleep(API_DELAY_MS);
    } catch {
      skipped++; continue;
    }

    if (hasExcludedGenre(details))       { skipped++;  continue; }
    if (isTelefilmByTitle(details))      { skipped++;  continue; }
    if (isSpectacle(details))            { skipped++;  continue; }
    if (isQuebecLocalProduction(details)){ dropQc++;   continue; }

    // v8.4 : source curatée → on ne jette plus sur le tier
    const isFrench = isFrenchProduction(details);
    const tierInfo = classifyTier(details);
    // v8.8 : BingeBase liste aussi beaucoup de petits films sortis directement en vidéo.
    // On n'ajoute que les vrais films de cinéma : sortis en salle en France, et pas « niche ».
    if (tierInfo.tier === 'niche' || !hasTheatricalReleaseFR(details.release_dates)) { dropNiche++; continue; }

    const cinemaDateFR = getTheatricalDateFR(details.release_dates);
    const cinemaDate   = cinemaDateFR ?? (details.release_date ? new Date(details.release_date) : null);
    const studios      = details.production_companies || [];
    const leadStudio   = studios.find((s) => STUDIO_VOD_DELAYS[s.id]);

    finalResults.push({
      title          : details.title || tmdbHit.title,
      plex_release   : formatDateFR(bb.date),
      tmdb_id        : tmdbHit.id,
      poster_path    : details.poster_path || tmdbHit.poster_path,
      original_title : details.original_title || tmdbHit.original_title,
      cinema_date    : cinemaDate ? formatDateFR(cinemaDate) : null,
      vote_average   : Math.round((details.vote_average ?? 0) * 10) / 10,
      vote_count     : details.vote_count ?? 0,
      genres         : (details.genres || []).map((g) => g.name),
      is_french      : isFrench,
      source         : 'bingebase',
      _tier          : tierInfo.tier,
      _tierScore     : tierInfo.score,
      _leadStudio    : leadStudio?.name || null,
      _sortDate      : bb.date.getTime(),
      _popularity    : details.popularity ?? tmdbHit.popularity ?? 0,
      _crossConfirmedBy: [],
    });

    log(`     ➕ Ajouté via BingeBase : ${details.title || tmdbHit.title} → ${formatDateFR(bb.date)} [${tierInfo.tier}]`);
    added++;
    existingIds.add(tmdbHit.id);
    existingByTitle.set(normalizeTitle(details.title || tmdbHit.title), finalResults[finalResults.length - 1]);
  }

  log(`     📊 ${confirmed} confirmations, ${corrected} dates corrigées, ${added} ajouts, ${dropQc} QC locaux jetés, ${dropNiche} niche non-FR jetés, ${skipped} ignorés`);
  return { confirmed, added, corrected };
}

// ═══════════════════════════════════════════════════════════════════════════════
// MODULE MAXBLIZZ — Enrichissement
// ═══════════════════════════════════════════════════════════════════════════════

async function enrichWithMaxblizz({ finalResults, monthStart, monthEnd, cache, overrides }) {
  log('\n  📡  Enrichissement MaxBlizz :');
  const mbReleases = await fetchMaxblizzReleases();
  if (mbReleases.length === 0) return { added: 0, overridden: 0 };

  const existingIds       = new Set(finalResults.map((m) => m.tmdb_id));
  const existingTitles    = new Set(finalResults.map((m) => normalizeTitle(m.title)));
  const existingOriginals = new Set(finalResults.map((m) => normalizeTitle(m.original_title || '')));

  let added = 0, overridden = 0, skipped = 0, dropQc = 0, dropNiche = 0;

  for (const mb of mbReleases) {
    const slugNorm = normalizeTitle(mb.title);
    let mbDate = mb.date;
    let isOverride = false;

    // Applique l'override manuel si présent
    const tokens = slugNorm.split(' ');
    const overrideKeys = [slugNorm];
    if (tokens.length >= 3) overrideKeys.push(tokens.slice(1).join(' '));
    if (tokens.length >= 4) overrideKeys.push(tokens.slice(2).join(' '));
    for (const k of overrideKeys) {
      if (overrides[k]) {
        mbDate = new Date(overrides[k].date);
        isOverride = true;
        log(`     ★ Override "${mb.title}" → ${formatDateFR(mbDate)} (${overrides[k].reason})`);
        break;
      }
    }

    if (mbDate < monthStart || mbDate > monthEnd) { skipped++; continue; }

    const tmdbHit = await tmdbSearchByTitle(mb.title);
    await sleep(API_DELAY_MS);
    if (!tmdbHit) {
      vlog(`     ✗ TMDB sans match pour "${mb.title}"`);
      skipped++;
      continue;
    }

    // Déjà présent par TMDB ID : on peut corriger la date si MaxBlizz est plus précis
    if (existingIds.has(tmdbHit.id)) {
      const existing = finalResults.find((m) => m.tmdb_id === tmdbHit.id);
      existing._crossConfirmedBy = existing._crossConfirmedBy || [];
      if (!existing._crossConfirmedBy.includes('maxblizz')) {
        existing._crossConfirmedBy.push('maxblizz');
      }
      const oldDate = existing.plex_release;
      const plusSure = ['officielle-fr', 'override-manuel'].includes(existing.source) && !isOverride;
      if (!plusSure && existing.plex_release !== formatDateFR(mbDate)) {
        const ecartJours = Math.abs(existing._sortDate - mbDate.getTime()) / 86400000;
        existing.plex_release = formatDateFR(mbDate);
        existing._sortDate    = mbDate.getTime();
        // v8.8 : date officielle US à 3 jours près = confirmée, elle garde son niveau de confiance
        const memeDate = existing.source === 'officielle-us' && ecartJours <= 3;
        existing.source       = isOverride ? 'override-manuel' : (memeDate ? 'officielle-us' : 'maxblizz');
        log(`     ↻ "${tmdbHit.title}" : ${oldDate} → ${formatDateFR(mbDate)} (maxblizz)`);
        overridden++;
      }
      continue;
    }

    // Garde-fou titres
    const tmdbTitleNorm = normalizeTitle(tmdbHit.title);
    const tmdbOrigNorm  = normalizeTitle(tmdbHit.original_title || '');
    if (existingTitles.has(tmdbTitleNorm) || existingOriginals.has(tmdbOrigNorm)) {
      skipped++; continue;
    }

    let details;
    try {
      details = await fetchMovieDetails(tmdbHit.id, cache);
      await sleep(API_DELAY_MS);
    } catch {
      skipped++; continue;
    }

    if (isQuebecLocalProduction(details)) {
      vlog(`     🚫 "${tmdbHit.title}" filtré (prod QC locale)`);
      dropQc++; continue;
    }

    // v8.4 : source curatée → on ne jette plus sur le tier
    const isFrench = isFrenchProduction(details);
    const tierInfo = classifyTier(details);
    if (!isFrench && tierInfo.tier === 'niche') {
      vlog(`     ⚠️  "${tmdbHit.title}" tier=niche (score=${tierInfo.score}) mais conservé (source MaxBlizz confirmée)`);
    }

    const cinemaDate = getTheatricalDateFR(details.release_dates) ?? (details.release_date ? new Date(details.release_date) : null);
    const studios    = details.production_companies || [];
    const leadStudio = studios.find((s) => STUDIO_VOD_DELAYS[s.id]);

    finalResults.push({
      title          : details.title || tmdbHit.title,
      plex_release   : formatDateFR(mbDate),
      tmdb_id        : tmdbHit.id,
      poster_path    : details.poster_path || tmdbHit.poster_path,
      original_title : details.original_title || tmdbHit.original_title,
      cinema_date    : cinemaDate ? formatDateFR(cinemaDate) : null,
      vote_average   : Math.round((details.vote_average ?? 0) * 10) / 10,
      vote_count     : details.vote_count ?? 0,
      genres         : (details.genres || []).map((g) => g.name),
      is_french      : isFrench,
      source         : isOverride ? 'override-manuel' : 'maxblizz',
      _tier          : tierInfo.tier,
      _tierScore     : tierInfo.score,
      _leadStudio    : leadStudio?.name || null,
      _sortDate      : mbDate.getTime(),
      _popularity    : details.popularity ?? tmdbHit.popularity ?? 0,
      _crossConfirmedBy: [],
    });

    log(`     ✓ Ajouté : ${details.title || tmdbHit.title} → ${formatDateFR(mbDate)} [${tierInfo.tier}]`);
    added++;
    existingIds.add(tmdbHit.id);
  }

  log(`     📊 ${added} ajouts, ${overridden} dates corrigées, ${dropQc} QC locaux jetés, ${dropNiche} niche non-FR jetés, ${skipped} ignorés`);
  return { added, overridden };
}

// ═══════════════════════════════════════════════════════════════════════════════
// PIPELINE PRINCIPAL
// ═══════════════════════════════════════════════════════════════════════════════

async function updateVOD() {
  const t0 = Date.now();
  log('🎬  updateVOD v9.0 — démarrage...');
  if (DRY_RUN)  log('   ⚙️  Mode --dry-run actif : aucune écriture du JSON final');
  if (VERBOSE)  log('   ⚙️  Mode --verbose actif : logs détaillés');
  log('');

  const now = new Date();
  const { monthStart, monthEnd, windowEnd } = computeTargetWindow(now);
  log(`📅  Mois cible strict : ${formatDateFR(monthStart)} → ${formatDateFR(monthEnd)}\n`);

  const cache     = loadCache();
  const overrides = loadOverrides();
  log(`💾  Cache TMDB : ${Object.keys(cache).length} entrées chargées`);
  log(`📋  Overrides chargés : ${Object.keys(overrides).length} entrées (${OVERRIDES_PATH})\n`);

  // ─── Phase 1 : Scan TMDB ─────────────────────────────────────────────────────
  const endpoints = buildScanEndpoints(monthStart, windowEnd);
  const rawMovies = [];
  let endpointsOk = 0;
  for (let i = 0; i < endpoints.length; i++) {
    const { name, url } = endpoints[i];
    process.stdout.write(`  🔎  [${String(i + 1).padStart(2, '0')}/${endpoints.length}] ${name.padEnd(22)} `);
    try {
      const results = await fetchAllPages(url);
      rawMovies.push(...results);
      endpointsOk++;
      log(`→ ${results.length} films`);
    } catch (err) {
      log(`⚠️  ${err.message}`);
    }
    await sleep(API_DELAY_MS);
  }

  const uniqueMovies = Array.from(new Map(rawMovies.map((m) => [m.id, m])).values());
  log(`\n  📦  ${uniqueMovies.length} films uniques\n`);

  // v8.8 : TMDB en panne → on s'arrête ici, l'ancien fichier reste en ligne
  if (endpointsOk < endpoints.length / 2 || uniqueMovies.length === 0) {
    throw new Error(`TMDB ne répond pas bien (${endpointsOk}/${endpoints.length} recherches réussies) : ancienne liste gardée.`);
  }

  // ─── Phase 2 : Analyse détaillée + filtres ───────────────────────────────────
  const finalResults = [];
  const dropReasons = {
    noDetails: 0, noReleaseDate: 0, excludedGenre: 0, telefilmByTitle: 0,
    spectacle: 0, tooShort: 0, ghostEntry: 0, noGenresAtAll: 0,
    noFRTheatrical: 0, lowQuality: 0, beforeWindow: 0, afterWindow: 0, delayTooShort: 0,
    quebecLocal: 0,
    nicheNonFrench: 0,
  };
  let cacheHits = 0;

  log('  🔬  Analyse détaillée :');
  for (const movie of uniqueMovies) {
    const cachedBefore = cache[String(movie.id)] && isCacheEntryFresh(cache[String(movie.id)]);
    if (cachedBefore) cacheHits++;
    if (!cachedBefore) await sleep(API_DELAY_MS);

    let details;
    try { details = await fetchMovieDetails(movie.id, cache); }
    catch { dropReasons.noDetails++; continue; }

    if (!details.release_date)      { dropReasons.noReleaseDate++; continue; }
    if (hasExcludedGenre(details))  { dropReasons.excludedGenre++; continue; }
    if (isTelefilmByTitle(details)) { dropReasons.telefilmByTitle++; continue; }
    if (isSpectacle(details))       { dropReasons.spectacle++; continue; }
    if (isTooShort(details))        { dropReasons.tooShort++; continue; }
    if (isGhostEntry(details))      { dropReasons.ghostEntry++; continue; }
    if (!details.genres || details.genres.length === 0) { dropReasons.noGenresAtAll++; continue; }

    if (isQuebecLocalProduction(details)) { dropReasons.quebecLocal++; continue; }

    const isFrench  = isFrenchProduction(details);
    const hasFRCine = hasTheatricalReleaseFR(details.release_dates);
    if (!hasFRCine) { dropReasons.noFRTheatrical++; continue; }

    // ── Filtre Qualité Composite v6 ─────────────────────────────────────────
    const voteCount  = details.vote_count ?? 0;
    const popularity = movie.popularity ?? details.popularity ?? 0;
    const isSafeVolume   = voteCount >= 5;
    const isNicheButReal = popularity >= 1.5;
    if (!isSafeVolume && !isNicheButReal) { dropReasons.lowQuality++; continue; }

    // Tier classification + filtre niche non-français (scan TMDB brut uniquement)
    const tierInfo = classifyTier(details);
    if (!isFrench && tierInfo.tier === 'niche') {
      vlog(`     🚫 ${details.title} filtré (niche non-FR, score=${tierInfo.score})`);
      dropReasons.nicheNonFrench++;
      continue;
    }

    const cinemaDateFR = getTheatricalDateFR(details.release_dates);
    const cinemaDate   = cinemaDateFR ?? new Date(details.release_date);
    if (isNaN(cinemaDate)) { dropReasons.noReleaseDate++; continue; }

    let   officialDigital = getOfficialDigitalDate(details.release_dates);
    const predicted       = predictVODDate(cinemaDate, details, isFrench);
    // v8.8 : pour un film français, une date américaine plus tardive que les 4 mois ne compte pas
    if (isFrench && officialDigital?.region === 'US' && officialDigital.date > predicted.date) officialDigital = null;

    let vodDate, source, leadStudio;
    if (officialDigital) {
      vodDate    = officialDigital.date;
      source     = `officielle-${officialDigital.region.toLowerCase()}`;
      leadStudio = predicted.leadStudio || null;
    } else if (predicted.method === 'studio-mapped') {
      vodDate    = predicted.date;
      source     = 'studio-mapped';
      leadStudio = predicted.leadStudio;
    } else {
      vodDate    = predicted.date;
      source     = 'prédite';
      leadStudio = null;
    }

    // ── Override manuel : priorité absolue ──
    const titleNorm = normalizeTitle(details.title || movie.title);
    const origNorm  = normalizeTitle(details.original_title || '');
    const overrideMatch = overrides[titleNorm] || overrides[origNorm];
    if (overrideMatch) {
      const overrideDate = new Date(overrideMatch.date);
      if (!isNaN(overrideDate)) {
        log(`     ★ Override "${details.title || movie.title}" → ${formatDateFR(overrideDate)} (${overrideMatch.reason})`);
        vodDate = overrideDate;
        source  = 'override-manuel';
      }
    }

    const actualDelayDays = (vodDate - cinemaDate) / 86400000;
    // v8.8 : on compare au délai du studio (avant : toujours 45 j, donc Universal & co étaient jetés)
    if (actualDelayDays < predicted.delay - 1 && !officialDigital && source !== 'override-manuel') {
      dropReasons.delayTooShort++; continue;
    }
    if (vodDate < monthStart) { dropReasons.beforeWindow++; continue; }
    if (vodDate > windowEnd)  { dropReasons.afterWindow++;  continue; }

    finalResults.push({
      title          : details.title || movie.title,
      plex_release   : formatDateFR(vodDate),
      tmdb_id        : movie.id,
      poster_path    : details.poster_path || movie.poster_path,
      original_title : details.original_title,
      cinema_date    : formatDateFR(cinemaDate),
      vote_average   : Math.round((details.vote_average ?? 0) * 10) / 10,
      vote_count     : voteCount,
      genres         : details.genres.map((g) => g.name),
      is_french      : isFrench,
      source,
      _tier          : tierInfo.tier,
      _tierScore     : tierInfo.score,
      _leadStudio    : leadStudio,
      _predictedDelay: predicted.delay,
      _sortDate      : vodDate.getTime(),
      _popularity    : popularity,
      _crossConfirmedBy: [],
    });

    const flag     = isFrench ? '🇫🇷' : '🌍';
    const srcShort = source.startsWith('officielle') ? '✓' : (source === 'studio-mapped' ? '◎' : '~');
    const tierTag  = tierInfo.tier === 'blockbuster' ? '★' : tierInfo.tier === 'mid' ? '·' : ' ';
    log(`     ${flag} ${srcShort}${tierTag} ${(details.title || '').padEnd(42).slice(0, 42)} → ${formatDateFR(vodDate)}`);
  }

  // ─── Phase 3 : Enrichissement MaxBlizz ───────────────────────────────────────
  await enrichWithMaxblizz({ finalResults, monthStart, monthEnd, cache, overrides });

  // ─── Phase 4 : BingeBase digital calendar ────────────────────────────────────
  await enrichWithBingebase({ finalResults, monthStart, monthEnd, cache });

  // ─── Phase 5 : Triangulation AlloCiné ────────────────────────────────────────
  // Une panne d'AlloCiné ne doit jamais empêcher la mise à jour
  if (ALLOCINE_ACTIF) {
    try { await enrichWithAllocine({ finalResults, monthStart, monthEnd, cache }); }
    catch (err) { console.warn(`     ⚠️  AlloCiné sauté : ${err.message}`); }
  }
  if (CINOCHE_ACTIF) {
    const copie = finalResults.map((f) => ({ ...f }));
    try { await enrichWithCinoche({ finalResults, monthStart, monthEnd, cache }); }
    catch (err) {   // panne en cours de route : on revient à la liste d'avant
      finalResults.splice(0, finalResults.length, ...copie);
      console.warn(`     ⚠️  cinoche.com sauté : ${err.message}`);
    }
  }
  await ajouterOverrides({ finalResults, monthStart, monthEnd, cache, overrides });

  // ─── Phase 6 : Scoring de confiance final ────────────────────────────────────
  log('\n  🎯  Calcul des scores de confiance :');
  for (const item of finalResults) {
    item.confidence = computeConfidence({
      source: item.source,
      crossConfirmedBy: item._crossConfirmedBy || [],
    });
  }

  // ─── Phase 7 : Tri, dédup, sérialisation ─────────────────────────────────────
  finalResults.sort((a, b) => {
    if (a._sortDate !== b._sortDate) return a._sortDate - b._sortDate;
    return b._popularity - a._popularity;
  });

  const deduped = Array.from(
    new Map(finalResults.map((m) => [m.title.toLowerCase().trim(), m])).values()
  );

  const output = deduped.map((m) => {
    const clean = {};
    for (const [k, v] of Object.entries(m)) {
      if (k.startsWith('_')) continue;
      clean[k] = v;
    }
    clean.tier        = m._tier;
    clean.lead_studio = m._leadStudio;
    return clean;
  });

  // v8.8 : liste vide ou presque, ou trop de fiches illisibles → on ne publie pas
  if (output.length < MIN_FILMS || dropReasons.noDetails > uniqueMovies.length / 4) {
    saveCache(cache);
    throw new Error(`Liste anormale (${output.length} films, ${dropReasons.noDetails} fiches illisibles) : ancienne liste gardée.`);
  }

  if (!DRY_RUN) {
    fs.mkdirSync(path.dirname(DATA_PATH), { recursive: true });
    const tmpPath = DATA_PATH + '.tmp';
    fs.writeFileSync(tmpPath, JSON.stringify(output, null, 2), 'utf8');
    fs.renameSync(tmpPath, DATA_PATH);
  }

  // ─── Phase 8 : Cleanup cache & récap ─────────────────────────────────────────
  const cutoff = Date.now() - 7 * 24 * 3600000;
  for (const k of Object.keys(cache)) {
    if (!cache[k]?._cachedAt || cache[k]._cachedAt < cutoff) delete cache[k];
  }
  saveCache(cache);

  const elapsed = ((Date.now() - t0) / 1000).toFixed(1);
  const frCount    = output.filter((m) => m.is_french).length;
  const intlCount  = output.length - frCount;
  const byTier     = output.reduce((acc, m) => { acc[m.tier] = (acc[m.tier] || 0) + 1; return acc; }, {});
  const bySource   = output.reduce((acc, m) => { acc[m.source] = (acc[m.source] || 0) + 1; return acc; }, {});
  const byConf     = output.reduce((acc, m) => { acc[m.confidence.level] = (acc[m.confidence.level] || 0) + 1; return acc; }, {});
  const avgConf    = output.length
    ? (output.reduce((s, m) => s + m.confidence.score, 0) / output.length).toFixed(2)
    : 'N/A';

  log('\n  ═══════════════════════════════════════════════════════════════════════');
  log(`  ✅ Terminé en ${elapsed}s — ${output.length} films générés`);
  log(`     🇫🇷 Français : ${frCount}    🌍 International : ${intlCount}`);
  log('  ─────────────────────────────────────────────────────────────────────');
  log(`     Par tier      : ${Object.entries(byTier).map(([k,v]) => `${k}=${v}`).join('  |  ')}`);
  log(`     Par source    : ${Object.entries(bySource).map(([k,v]) => `${k}=${v}`).join('  |  ')}`);
  log(`       ↳ bingebase : ${bySource['bingebase'] || 0} films ajoutés directement`);
  log(`     Par confiance : ${Object.entries(byConf).map(([k,v]) => `${k}=${v}`).join('  |  ')}`);
  log(`     Confiance moyenne : ${avgConf} / 1.00`);
  log('  ─────────────────────────────────────────────────────────────────────');
  log(`     Filtres écartés :`);
  log(`        • Qualité faible       : ${dropReasons.lowQuality}`);
  log(`        • Niche non-FR         : ${dropReasons.nicheNonFrench}`);
  log(`        • Prod québécoise loc. : ${dropReasons.quebecLocal}`);
  log(`        • Pas de sortie FR     : ${dropReasons.noFRTheatrical}`);
  log(`        • Théâtre/spectacle    : ${dropReasons.spectacle}`);
  log(`        • Téléfilm par titre   : ${dropReasons.telefilmByTitle}`);
  log(`        • Genre exclu          : ${dropReasons.excludedGenre}`);
  log(`        • Fantôme              : ${dropReasons.ghostEntry}`);
  log(`        • Trop court           : ${dropReasons.tooShort}`);
  log(`        • Délai trop court     : ${dropReasons.delayTooShort}`);
  log(`        • Hors fenêtre (avant) : ${dropReasons.beforeWindow}`);
  log(`        • Hors fenêtre (après) : ${dropReasons.afterWindow}`);
  log(`     Cache TMDB hits        : ${cacheHits} / ${uniqueMovies.length}`);
  log('  ═══════════════════════════════════════════════════════════════════════');

  if (DRY_RUN) log('\n  ⚙️  Mode dry-run : le fichier final N\'a PAS été écrit.');
  else         log(`\n  💾  Fichier écrit : ${DATA_PATH}`);
}

updateVOD().catch((err) => {
  console.error('❌ Erreur fatale :', err);
  process.exit(1);
});
