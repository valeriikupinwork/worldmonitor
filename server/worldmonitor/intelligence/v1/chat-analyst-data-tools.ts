/**
 * The World Monitor data tools WM Analyst's data router can pick (#12102).
 *
 * The phrase lists in chat-analyst-datasets.ts reached 35 of 75 questions the
 * dashboard can answer. A model that reads one line per tool reached 67. This
 * module is that list: one entry per tool, under the name the MCP server gives
 * it, with the line the router reads and the blocks a pick loads.
 *
 * A pick names a tool and, where the tool holds several datasets, which of
 * them. It carries nothing else. The MCP tools' own filter arguments (country,
 * symbols, limit) emptied whole answers when a model chose them, so each
 * renderer reads the full payload and picks its rows from the question: the
 * places it names first, then its other words.
 *
 * The blocks read the same seeded Redis keys the MCP tools read, through the
 * dataset loader, so a failed read gets the loader's "did not load" notice.
 * `api/mcp/dispatch.ts` is not imported: with it the chat-analyst edge bundle
 * passes the 1 MiB ceiling. tests/chat-analyst-data-tools.test.mts checks each
 * key against the MCP registry and the health registry instead.
 *
 * Every string that reaches a block goes through `clean`
 * (`sanitizeForPromptLine`): each payload carries third-party text.
 */
import {
  CHOKEPOINTS,
  DATASET_BY_ID,
  MAX_DATASET_BLOCK_CHARS,
  capLines,
  clean,
  countBy,
  countryName,
  enumWord,
  int,
  isRow,
  num,
  plural,
  rows,
  scopeCodes,
  scopeLabel,
  snapshotLine,
  textInScope,
  utcDay,
  utcMinute,
  type AnalystDatasetId,
  type ChokepointName,
  type DatasetBlockDefinition,
  type DatasetBuildInput,
  type DatasetSourceInput,
  type Row,
} from './chat-analyst-datasets';
import type { GeoScope } from './chat-analyst-geo-scope';
import { normalizePhrase } from './chat-analyst-vocabulary';
import { computeEnergyShockScenario } from './compute-energy-shock';
import type { ChokepointDependency } from '../../../../src/generated/server/worldmonitor/supply_chain/v1/service_server';
import type { ComputeEnergyShockScenarioResponse } from '../../../../src/generated/server/worldmonitor/intelligence/v1/service_server';
import { FOOD_STOCKS_WORLD_KEY } from '../../resilience/v1/_food-stocks-query';
import {
  CHOKEPOINT_DEPENDENCIES_KEY,
  chokepointDependencyShardKey,
  enforceDependencyRedistributionPolicy,
  isMatchingShard,
  mapChokepointDependency,
} from '../../supply-chain/v1/_vulnerability-projection';
import { M49_TO_WTO_CODE } from '../../trade/v1/_tradestats-tariff';
import { EU_MEMBER_REPORTERS } from '../../trade/v1/get-bilateral-tariff';
import { CII_RISK_SCORE_CACHE_KEYS } from '../../../_shared/cache-keys';
import { filterRevokedUrls, readRevokedUrlSet } from '../../../_shared/digest-revocations';
import { LASTGOOD_MAX_AGE_MS, lastGoodKey } from '../../news/v1/_lastgood';
import { loadKeywordSpikes, type KeywordSpikesResult } from '../../../_shared/keyword-spikes';
import UN_TO_ISO2 from '../../../../scripts/shared/un-to-iso2.json';
import ISO2_TO_ISO3 from '../../../../shared/iso2-to-iso3.js';
import { countryMentionTerms } from '../../../../shared/country-mention.js';
import { DEFAULT_MIN_SPIKE_COUNT } from '../../../../shared/keyword-spike-core.js';
import { scoreHotspotEscalation, type HotspotEscalationReading } from '../../../../shared/analysis-mcp-adapters';
import { INTEL_HOTSPOTS } from '../../../../shared/geo-data';

// ── Shared row helpers ───────────────────────────────────────────────────────

/** `+2.1`, `-0.4`, `0.0`. */
function signed(n: number, digits = 1): string {
  return `${n > 0 ? '+' : ''}${n.toFixed(digits)}`;
}

function iso2(v: unknown): string {
  return clean(v, 2).toUpperCase();
}

/** `a 12, b 3`, largest first, capped. */
function tally(pairs: ReadonlyArray<[string, number]>, cap: number): string {
  return pairs.slice(0, cap).map(([k, n]) => `${k} ${int(n)}`).join(', ');
}

/** The line that keeps a capped list from reading as the whole set. */
function shownOf(shown: number, total: number, what: string): string[] {
  return shown < total ? [`Shows ${int(shown)} of ${int(total)} ${what}.`] : [];
}

/**
 * `head`, then as many of `rowLines` as the block's size cap and `max` allow,
 * then the line that says how many were left out. The loader cuts a block at
 * the cap, and a list cut there loses that line: this one never reaches it.
 */
export function fitRows(head: readonly string[], rowLines: readonly string[], what: string, max = rowLines.length): string[] {
  const out = [...head];
  // Room is kept for the closing line at its longest, so it is never the part that gets cut.
  const closing = shownOf(0, rowLines.length, what)[0]?.length ?? 0;
  let used = head.reduce((sum, line) => sum + line.length + 1, 0) + closing + int(rowLines.length).length;
  let shown = 0;
  for (const line of rowLines.slice(0, max)) {
    if (used + line.length + 1 > MAX_DATASET_BLOCK_CHARS) break;
    out.push(line);
    used += line.length + 1;
    shown += 1;
  }
  return [...out, ...shownOf(shown, rowLines.length, what)];
}

/** The question's own words, minus the ones every question carries. */
const QUESTION_STOP_WORDS = new Set([
  'the', 'and', 'for', 'are', 'was', 'were', 'what', 'which', 'where', 'when', 'how', 'who', 'why', 'does', 'did',
  'has', 'have', 'had', 'any', 'there', 'this', 'that', 'with', 'from', 'into', 'about', 'right', 'now', 'today',
  'much', 'many', 'most', 'more', 'than', 'doing', 'going', 'been', 'being', 'its', 'their', 'our', 'index', 'rate',
  'rates', 'level', 'levels', 'data', 'world', 'global', 'current', 'currently', 'latest', 'say', 'says', 'tell',
]);

function questionWords(question: string): string[] {
  return question.split(' ').filter((w) => w.length >= 3 && !QUESTION_STOP_WORDS.has(w));
}

/** Rows that share the most words with the question come first; order is otherwise kept. */
function namedFirst<T>(items: readonly T[], question: string, text: (item: T) => string, ignore: readonly string[] = []): { ordered: T[]; named: number } {
  const words = questionWords(question).filter((w) => !ignore.includes(w));
  const matchCount = (item: T) => {
    const haystack = ` ${normalizePhrase(text(item))} `;
    // `normalizePhrase` folds a possessive into its word: "England's" arrives as "englands".
    return words.filter((w) => haystack.includes(` ${w} `) || (w.endsWith('s') && haystack.includes(` ${w.slice(0, -1)} `))).length;
  };
  const hits = new Map(items.map((item) => [item, matchCount(item)] as const));
  const ordered = [...items].sort((a, b) => hits.get(b)! - hits.get(a)!);
  return { ordered, named: items.filter((item) => hits.get(item)! > 0).length };
}

// ── Weather alerts ───────────────────────────────────────────────────────────

const ALERT_SEVERITY_RANK: Record<string, number> = { extreme: 3, severe: 2, moderate: 1 };
const ALERT_SOURCES: Record<string, string> = { nws: 'the US National Weather Service', eccc: 'Environment Canada', swic: 'the WMO severe-weather hub' };
const ALERT_AGENCIES = [
  { phrases: ['national weather service', 'nws'], code: 'US', label: 'the United States' },
  { phrases: ['environment canada'], code: 'CA', label: 'Canada' },
];

export function buildWeatherAlerts(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !Array.isArray(data.alerts)) return null;
  // The snapshot can be most of an hour old, and the seeder carries a failed source's alerts over from the one before.
  // An alert whose own expiry has passed is no longer in force. One with no usable expiry stays.
  const snapshot = rows(data.alerts);
  const all = snapshot.filter((a) => !(Date.parse(String(a.expires ?? '')) < input.nowMs));
  const expired = snapshot.length - all.length;
  const failed = (Array.isArray(data.failedSources) ? data.failedSources : []).flatMap((source) => ALERT_SOURCES[String(source)] ?? []);
  const severity = (a: Row) => clean(a.severity, 12).toLowerCase();
  // A question that names an issuing agency and no place is about that agency's country.
  const agency = input.scope ? undefined : ALERT_AGENCIES.find((a) => a.phrases.some((phrase) => input.question.includes(` ${phrase} `)));
  const codes = input.scope ? scopeCodes(input.scope) : agency ? new Set([agency.code]) : null;
  const where = input.scope ? scopeLabel(input.scope) : agency?.label ?? '';
  const listed = (codes ? all.filter((a) => codes.has(iso2(a.countryCode))) : all)
    .sort((a, b) => (ALERT_SEVERITY_RANK[severity(b)] ?? 0) - (ALERT_SEVERITY_RANK[severity(a)] ?? 0));

  const lines = [
    `Weather alerts in force from the US National Weather Service, Environment Canada and the WMO severe-weather hub: ${all.length} in this snapshot${all.length ? ` (${tally(countBy(all, severity), 4)})` : ''}.${expired ? ` ${expired} more had expired by the time of this answer and ${expired === 1 ? 'is' : 'are'} left out.` : ''} The feed keeps the strongest alerts up to a cap of 50 across all countries, so it is not every alert in force. ${snapshotLine(input.fetchedAt)}`.trim(),
  ];
  if (failed.length) {
    const names = failed.length > 1 ? `${failed.slice(0, -1).join(', ')} and ${failed[failed.length - 1]}` : failed[0]!;
    lines.push(`${names.charAt(0).toUpperCase()}${names.slice(1)} could not be reached for this snapshot. ${failed.length > 1 ? 'Their' : 'Its'} alerts are carried over from the snapshot before, and newer ones are missing.`);
  }
  if (all.length) lines.push(`By country: ${tally(countBy(all, (a) => countryName(a.countryCode)), 8)}.`);
  if (codes && listed.length === 0) {
    lines.push(`None of the alerts listed is in ${where}. The list is capped, so that does not show no alert is in force there.`);
    return lines.join('\n');
  }
  if (codes) {
    const split = tally(countBy(listed, severity), 4);
    lines.push(`In ${where}: ${listed.length}${split ? ` (${split})` : ''}. By type: ${tally(countBy(listed, (a) => clean(a.event, 40)), 6)}.`);
  }
  const alertLines = listed.map((a) => {
    const event = clean(a.event, 40) || 'Alert';
    // An NWS headline opens by repeating the event name; what follows is the timing.
    const headline = clean(a.headline, 140);
    const detail = headline.toLowerCase().startsWith(event.toLowerCase()) ? headline.slice(event.length).trim() : headline;
    return `- ${event} (${severity(a) || 'severity not given'}), ${clean(a.areaDesc, 70) || 'area not given'}${codes ? '' : `, ${countryName(a.countryCode)}`}`
      + `${detail ? `: ${detail.slice(0, 100)}` : ''}`;
  });
  return fitRows(lines, alertLines, codes ? `alerts listed for ${where}, strongest first` : 'alerts, strongest first', 9).join('\n');
}

// ── Temperature and precipitation anomalies ──────────────────────────────────

const ANOMALY_RANK: Record<string, number> = { extreme: 2, moderate: 1 };

export function buildClimateAnomalies(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !Array.isArray(data.anomalies)) return null;
  const all = rows(data.anomalies).filter((a) => num(a.tempDelta) !== null);
  const severity = (a: Row) => enumWord(a.severity, 'ANOMALY_SEVERITY_');
  const sorted = [...all].sort((a, b) => (ANOMALY_RANK[severity(b)] ?? 0) - (ANOMALY_RANK[severity(a)] ?? 0)
    || Math.abs(num(b.tempDelta)!) - Math.abs(num(a.tempDelta)!));
  const { ordered } = namedFirst(sorted, input.question, (a) => clean(a.zone, 40));
  const flagged = all.filter((a) => (ANOMALY_RANK[severity(a)] ?? 0) > 0);

  const lines = [
    `Mean temperature and mean daily precipitation over 7 days (${clean(all[0]?.period, 30) || 'period not given'}) against the 1991-2020 normal for the month, at one reference point in each of ${all.length} monitored zones. The zones are regions and climate-sensitive areas, not every country. ${snapshotLine(input.fetchedAt)}`.trim(),
    flagged.length
      ? `${flagged.length} of ${all.length} zones are flagged moderate or extreme; the rest are within the normal range.`
      : `No zone is flagged moderate or extreme: all ${all.length} are within the normal range.`,
  ];
  for (const a of ordered) {
    const precip = num(a.precipDelta);
    const flag = (ANOMALY_RANK[severity(a)] ?? 0) > 0 ? `${severity(a)}, ${enumWord(a.type, 'ANOMALY_TYPE_')}` : 'within the normal range';
    lines.push(`- ${clean(a.zone, 40) || 'Unnamed zone'}: ${signed(num(a.tempDelta)!)} °C${precip !== null ? `, precipitation ${signed(precip)} mm a day` : ''} (${flag})`);
  }
  return lines.join('\n');
}

// ── Air quality ──────────────────────────────────────────────────────────────

export function buildAirQuality(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !Array.isArray(data.stations)) return null;
  const all = rows(data.stations).filter((s) => num(s.aqi) !== null);
  const codes = input.scope ? scopeCodes(input.scope) : null;
  const byAqi = (a: Row, b: Row) => num(b.aqi)! - num(a.aqi)!;
  const byReading = (codes ? all.filter((s) => codes.has(iso2(s.country_code))) : all).sort(byAqi);
  // A station matches when the question holds a part of its name whole: "San Francisco" in
  // "San Francisco-Oakland-Fremont". Its country is the scope's job, and a short part is too common a word.
  const matching = byReading.filter((s) => clean(s.city, 60).split(/[-,/()|]/).map(normalizePhrase)
    .some((part) => part.length >= 5 && part !== normalizePhrase(countryName(s.country_code)) && input.question.includes(` ${part} `)));
  const listed = matching.length ? [...matching, ...byReading.filter((s) => !matching.includes(s))] : byReading;
  const highest = matching.length ? 'Stations matching the question first, then the highest readings' : 'Highest readings';
  const risk = (s: Row) => clean(s.risk_level, 30).toLowerCase();
  // Some operators name a sensor after its country. Bare, that row reads as the national figure.
  const stationName = (s: Row) => {
    const name = clean(s.city, 60);
    return name && name.toLowerCase() === countryName(s.country_code).toLowerCase() ? `One station labelled "${name}", not a national figure` : name || 'Unnamed station';
  };
  const stationLine = (s: Row) => `- ${stationName(s)}${(codes && codes.size === 1) || !countryName(s.country_code) ? '' : `, ${countryName(s.country_code)}`}: `
    + `AQI ${int(num(s.aqi)!)}${num(s.pm25) !== null ? `, PM2.5 ${num(s.pm25)} µg/m³` : ''}, ${risk(s) || 'unrated'}`;

  const lines = [
    `PM2.5 readings from ${int(all.length)} monitoring stations in ${new Set(all.map((s) => iso2(s.country_code))).size} countries, as US AQI (capped at 500). Each row is one station, named as its operator names it, not a city average. ${snapshotLine(num(data.fetchedAt) ?? input.fetchedAt)}`.trim(),
  ];
  if (all.length) lines.push(`By level: ${tally(countBy(all, risk), 5)}.`);
  if (codes && listed.length === 0) {
    lines.push(`No station in the feed is in ${scopeLabel(input.scope!)}.`);
    return lines.join('\n');
  }
  if (codes) {
    lines.push(`In ${scopeLabel(input.scope!)}: ${int(listed.length)} stations (${tally(countBy(listed, risk), 5)}). ${highest}:`);
  } else {
    const hazardous = all.filter((s) => risk(s) === 'hazardous');
    const worst = all.filter((s) => risk(s) === 'hazardous' || risk(s) === 'unhealthy');
    if (worst.length) lines.push(`${int(worst.length)} stations read unhealthy or hazardous. By country: ${tally(countBy(worst, (s) => countryName(s.country_code)), 8)}.`);
    if (hazardous.length) lines.push(`The ${int(hazardous.length)} hazardous stations, by country: ${tally(countBy(hazardous, (s) => countryName(s.country_code)), 8)}.`);
    lines.push(`${highest} worldwide:`);
  }
  return fitRows(lines, listed.map(stationLine), matching.length ? 'stations, the ones matching the question first' : 'stations, highest first', 10).join('\n');
}

// ── Reservoir levels ─────────────────────────────────────────────────────────

/** Statuses worth a row before a reservoir at its normal level. */
const RESERVOIR_STATUS_RANK: Record<string, number> = {
  record_low: 6, falling_fast: 5, low: 4, record_high: 3, rising_fast: 3, high: 2, normal: 1,
};

export function buildReservoirLevels(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !Array.isArray(data.reservoirs)) return null;
  const all = rows(data.reservoirs);
  const status = (r: Row) => clean(r.status, 24);
  const codes = input.scope ? scopeCodes(input.scope) : null;
  const touches = (r: Row) => codes !== null
    && (codes.has(iso2(r.country)) || (Array.isArray(r.riparians) && r.riparians.some((c) => codes.has(iso2(c)))));
  const inScope = codes ? all.filter(touches) : [];
  const byStatus = (a: Row, b: Row) => (RESERVOIR_STATUS_RANK[status(b)] ?? 0) - (RESERVOIR_STATUS_RANK[status(a)] ?? 0);
  const { ordered, named } = namedFirst([...(codes ? inScope : all)].sort(byStatus), input.question, (r) => `${clean(r.name, 80)} ${clean(r.river, 40)}`);

  const lines = [
    `Water-surface height of ${all.length} strategic reservoirs and lakes, from NASA ICESat-2 satellite altimetry. It is a level in metres, not a stored volume or a percent full, and a reading reaches NASA 50 to 70 days after the satellite pass. ${snapshotLine(num(data.fetchedAt) ?? input.fetchedAt)}`.trim(),
    `By status: ${tally(countBy(all, (r) => status(r).replace(/_/g, ' ')), 8)}.`,
  ];
  if (codes && inScope.length === 0) {
    lines.push(`None of the ${all.length} is in ${scopeLabel(input.scope!)} or on a river it shares. Countries with a tracked reservoir: ${[...new Set(all.map((r) => countryName(r.country)))].filter(Boolean).sort().join(', ')}.`);
    return lines.join('\n');
  }
  if (codes) lines.push(`In or shared with ${scopeLabel(input.scope!)}: ${inScope.length}.`);
  const reservoirLines = ordered.map((r) => {
    const latest = isRow(r.latest) ? r.latest : {};
    const level = num(latest.levelM);
    const year = num(r.change365dM);
    const range = num(r.percentOfRange);
    return `- ${clean(r.name, 70) || 'Unnamed reservoir'} (${countryName(r.country)}${clean(r.river, 30) ? `, ${clean(r.river, 30)}` : ''}): ${status(r).replace(/_/g, ' ') || 'status not given'}`
      + `${level !== null ? `; ${level.toFixed(1)} m on ${clean(latest.date, 10) || 'date not given'}` : '; no recent reading'}`
      + `${year !== null ? `; ${signed(year)} m over 12 months` : ''}`
      + `${range !== null ? `; at ${Math.round(range)}% of its recorded range` : ''}`;
  });
  const what = codes ? 'reservoirs there' : named ? 'reservoirs, the ones the question names first' : 'reservoirs, the ones off their normal level first';
  return fitRows(lines, reservoirLines, what, 8).join('\n');
}

// ── India Meteorological Department marine bulletins ─────────────────────────

/** IMD writes "NIL", "NIL." or "NIL AT ALL PORTS" for an empty field. */
function imdText(v: unknown, max: number): string {
  const text = clean(v, max);
  return /^nil\b/i.test(text) ? '' : text;
}

function seaName(page: unknown): string {
  return clean(page, 40).split('-').map((w) => (w === 'of' ? w : w.charAt(0).toUpperCase() + w.slice(1))).join(' ');
}

const IMD_PORT_DISTANCE = /\d[\d,]* km [a-z-]+ of [^()]+ \([^)]*\)/g;

/**
 * IMD's first sentence ends in the distances to six ports. The nearest one and
 * the nearest one in India stay: without them a system far out at sea reads as
 * one off the coast.
 */
function nearestLand(sentence: string): string {
  const at = sentence.search(/, about \d[\d,]* km /);
  if (at < 0) return sentence;
  const km = (place: string) => Number(place.slice(0, place.indexOf(' km')).replace(/,/g, ''));
  const places = [...(sentence.slice(at).match(IMD_PORT_DISTANCE) ?? [])].sort((x, y) => km(x) - km(y));
  const kept = [...new Set([places[0], places.find((place) => /India\)$/.test(place))])].filter(Boolean);
  return `${sentence.slice(0, at)}${kept.length ? `, about ${kept.join(' and ')}` : ''}.`;
}

/** A bulletin's outlook, whole sentences only. */
function imdOutlook(v: unknown, max: number): string {
  const sentences = imdText(v, 1200).split(/(?<=[a-z)]\.)\s+(?=[A-Z])/);
  let out = '';
  for (const [i, sentence] of sentences.entries()) {
    const next = i === 0 ? nearestLand(sentence) : sentence;
    if (out.length + next.length + 1 > max) break;
    out += `${out ? ' ' : ''}${next}`;
  }
  return out;
}

const IMD_PRODUCT_NAMES: Record<string, string> = { seaBulletin: 'sea-area bulletins', coastalBulletin: 'coastal bulletins' };

/** Which sea each coastal bulletin page faces. The pages are the seeder's closed list. */
const IMD_COAST_SIDES = [
  { sea: 'bay-of-bengal', label: 'Bay of Bengal side', pages: ['west-bengal-andaman-nicobar', 'odisha', 'tamil-nadu', 'andhra-pradesh'] },
  { sea: 'arabian-sea', label: 'Arabian Sea side', pages: ['kerala-karnataka-lakshadweep', 'gujarat', 'maharashtra-goa'] },
];

function portSignalLine(coastal: readonly Row[], signals: readonly Row[], seaOrder: readonly string[]): string {
  if (signals.length === 0) return `No port warning signal is hoisted on the ${coastal.length} Indian coastal stretches.`;
  const names = (list: readonly Row[]) => list.map((b) => clean(b.area, 30)).join(', ');
  const groups = [...IMD_COAST_SIDES]
    .sort((x, y) => seaOrder.indexOf(x.sea) - seaOrder.indexOf(y.sea))
    .map((side) => ({ label: side.label, list: signals.filter((b) => side.pages.includes(clean(b.page, 40))) }));
  const placed = new Set(groups.flatMap((group) => group.list));
  groups.push({ label: 'Other', list: signals.filter((b) => !placed.has(b)) });
  return `Port warning signals are hoisted on ${signals.length} of ${coastal.length} Indian coastal stretches. `
    + groups.filter((group) => group.list.length > 0).map((group) => `${group.label}: ${names(group.list)}.`).join(' ');
}

export function buildCycloneBulletins(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !Array.isArray(data.seaBulletins)) return null;
  const sea = rows(data.seaBulletins);
  const coastal = rows(data.coastalBulletins);
  const cyclones = rows(data.cyclones);
  const pages = [...new Set(sea.map((b) => clean(b.page, 40)))];
  const asked = pages.filter((page) => input.question.includes(` ${normalizePhrase(page)} `));
  const orderedPages = [...asked, ...pages.filter((page) => !asked.includes(page))];
  const incomplete = isRow(data.products)
    ? Object.entries(data.products).filter(([, p]) => isRow(p) && (p.status === 'partial' || p.status === 'failed')).map(([name]) => IMD_PRODUCT_NAMES[name] ?? clean(name, 30))
    : [];

  const head = [
    `India Meteorological Department sea and coastal bulletins. A depression or storm shows here as a sea-area warning. Named cyclone tracks are in the Natural Events dataset, not this one. ${snapshotLine(num(data.generatedAt) ?? input.fetchedAt)}`.trim(),
  ];
  if (incomplete.length) head.push(`Not fully refreshed in this snapshot: ${incomplete.join(', ')}. An area with no warning below may be missing its newest bulletin.`);
  if (cyclones.length) head.push(`Cyclones tracked by the bulletin: ${cyclones.map((c) => clean(c.name ?? c.id, 40)).filter(Boolean).join(', ')}.`);

  const seas = orderedPages.map((page) => {
    const areas = sea.filter((b) => clean(b.page, 40) === page);
    const warned = areas.filter((b) => b.hasTttWarning === true && imdText(b.tttWarning, 200));
    const first = areas[0]!;
    const warning = warned.length ? imdText(warned[0]!.tttWarning, 200) : '';
    const status = `${seaName(page)}, ${areas.length} sea areas, issued ${utcMinute(num(first.issuedAt))} by ${clean(first.issuedBy, 30) || 'IMD'}: `
      + (warned.length ? `${warned.length === areas.length ? `all ${areas.length}` : `${warned.length} of ${areas.length}`} under warning.` : 'no warning in force.');
    return {
      areas,
      warned,
      warning,
      status,
      header: warning ? `${status} Warning text: ${warning}` : status,
      // A question that names one sea gets that sea's detail; the other keeps its header.
      detailed: asked.length === 0 || asked.includes(page),
      named: asked.includes(page),
      summary: [] as string[],
      rows: [] as string[],
    };
  });
  const signals = coastal.filter((b) => b.hasPortSignal === true && imdText(b.portSignal, 120));
  const ports = coastal.length ? [portSignalLine(coastal, signals, orderedPages)] : [];

  // The lines above always go in. Detail is added while the block has room, so
  // the size cap never cuts a line: each sea's summary first, then area rows.
  let room = MAX_DATASET_BLOCK_CHARS - [...head, ...seas.map((s) => s.header), ...ports].join('\n').length;
  const fits = (line: string, reserve = 0) => {
    if (line.length + 1 + reserve > room) return false;
    room -= line.length + 1;
    return true;
  };
  const seaState = (b: Row) => imdText(b.seaCondition, 50).replace(/\.$/, '');
  const takeRows = (list: readonly Row[], max: number, line: (b: Row) => string, closing: (shown: number) => string): string[] => {
    const reserve = closing(0).length + 1;
    const shown = list.slice(0, max).map(line).filter((row) => fits(row, reserve));
    return shown.length > 0 && shown.length < list.length && fits(closing(shown.length)) ? [...shown, closing(shown.length)] : shown;
  };
  /** One line of sea states: as many areas as fit, and how many of them that is when some are left out. */
  const seaStateLine = (label: string, list: readonly Row[], group: string): string[] => {
    const states = list.map((b) => `${clean(b.area, 40)} ${seaState(b) || 'not given'}`);
    for (let shown = states.length; shown > 0; shown -= 1) {
      const line = `${label}: ${states.slice(0, shown).join('; ')}.`
        + (shown < states.length ? ` Sea state is listed for ${shown} of the ${states.length} ${group}.` : '');
      if (fits(line)) return [line];
    }
    return [];
  };

  for (const s of seas.filter((part) => part.detailed)) {
    if (s.warned.length) {
      const outlook = imdOutlook(s.warned[0]!.synopticSituation, Math.min(700, room - 10));
      if (!outlook || !fits(`Outlook: ${outlook}`)) continue;
      s.summary.push(`Outlook: ${outlook}`);
      // IMD's outlook opens by repeating the warning text: one copy is enough.
      if (outlook.toLowerCase().includes(s.warning.toLowerCase().replace(/\.$/, ''))) {
        room += s.header.length - s.status.length;
        s.header = s.status;
      }
    } else if (s.named) {
      s.summary.push(...seaStateLine('Sea state by area', s.areas, 'areas'));
    } else {
      const spread = countBy(s.areas, seaState);
      const line = `Sea state across its ${s.areas.length} areas: ${tally(spread, 4)}.`;
      if (spread.length && fits(line)) s.summary.push(line);
    }
  }
  for (const s of seas.filter((part) => part.detailed)) {
    if (s.warned.length) {
      s.rows = takeRows(
        s.warned,
        2,
        (b) => `- ${clean(b.area, 40)}: wind ${imdText(b.wind, 60) || 'not given'}; sea ${seaState(b) || 'not given'}`,
        (shown) => `Wind and sea state are listed for ${shown} of the ${s.warned.length} areas under warning.`,
      );
      // The asked sea's other areas: no warning there, and still a sea state a ship reads.
      const unwarned = s.areas.filter((b) => !s.warned.includes(b));
      if (s.named && unwarned.length) s.rows.push(...seaStateLine('Sea state in the areas not under warning', unwarned, 'areas not under warning'));
    } else if (s.named) {
      s.rows = takeRows(
        s.areas.filter((b) => imdText(b.wind, 200)),
        s.areas.length,
        (b) => `- ${clean(b.area, 40)}: wind ${imdText(b.wind, 200)}`,
        (shown) => `Wind is listed for ${shown} of the ${s.areas.length} areas.`,
      );
    }
  }

  const lines = [...head, ...seas.flatMap((s) => [s.header, ...s.summary, ...s.rows]), ...ports];
  // Every stretch is named above; a signal's own wording is added while it fits.
  for (const b of signals.slice(0, 3)) {
    const line = `- ${clean(b.area, 40)}: ${imdText(b.portSignal, 100)}`;
    if (!fits(line)) break;
    lines.push(line);
  }
  return lines.join('\n');
}

// ── Freight rates ────────────────────────────────────────────────────────────

const FREIGHT_MONTH_MS = 30 * 86_400_000;

interface FreightReading { name: string; line: string; monthPct: number | null }

function freightReading(idx: Row): FreightReading {
  const name = clean(idx.name, 60);
  const history = rows(idx.history).filter((p) => typeof p.date === 'string' && num(p.value) !== null);
  const latest = history[history.length - 1];
  const prior = history[history.length - 2];
  const value = num(idx.currentValue) ?? (latest ? num(latest.value) : null);
  if (value === null) return { name, line: `- ${name}: no current reading`, monthPct: null };
  const parts = [`${int(value)}${latest ? ` on ${clean(latest.date, 10)}` : ''}`];
  // A Shanghai exchange row carries the exchange's own comparison: `periodChangePct`, with `priorPeriodValue` and its date
  // when the exchange published the level too. That period is the comparison, ahead of the stored point before the latest,
  // which can be more than one period back. All three are null unless the exchange published a dated change.
  // Other rows compare against the stored point before the latest. On a first seed there is none, and `previousValue`
  // stands in: a display field the seeder fills with the current level when the source gave no prior, so an equal value
  // is not a reading.
  const exchange = 'priorPeriodValue' in idx || 'periodChangePct' in idx;
  const published = exchange ? { pct: num(idx.periodChangePct), level: num(idx.priorPeriodValue), date: clean(idx.priorPeriodDate, 10) } : null;
  const shown = num(idx.previousValue);
  const before = published?.level ? { value: published.level, date: published.date }
    : published?.pct !== null && published?.pct !== undefined ? null
    : prior && num(prior.value) ? { value: num(prior.value)!, date: clean(prior.date, 10) }
    : !exchange && shown && shown !== value ? { value: shown, date: '' } : null;
  if (before) {
    // Beside a level the exchange published, the percentage is the exchange's own too.
    parts.push(`${signed(published?.level && published.pct !== null ? published.pct : (value - before.value) / Math.abs(before.value) * 100)}% from ${int(before.value)}${before.date ? ` on ${before.date}` : ', the reading before it'}`);
  } else if (published && published.pct !== null) {
    parts.push(`${signed(published.pct)}% from the reading ${published.date ? `on ${published.date}` : 'before it'}, as the exchange published it`);
  }
  // A weekly or daily series also gets the reading closest to a month back.
  let monthPct: number | null = null;
  const latestMs = latest ? Date.parse(String(latest.date)) : Number.NaN;
  const priorMs = prior ? Date.parse(String(prior.date)) : Number.NaN;
  if (Number.isFinite(latestMs) && Number.isFinite(priorMs) && latestMs - priorMs < FREIGHT_MONTH_MS / 2) {
    const target = latestMs - FREIGHT_MONTH_MS;
    const monthAgo = history
      .filter((p) => Math.abs(Date.parse(String(p.date)) - target) <= 10 * 86_400_000)
      .sort((a, b) => Math.abs(Date.parse(String(a.date)) - target) - Math.abs(Date.parse(String(b.date)) - target))[0];
    if (monthAgo && monthAgo !== prior && num(monthAgo.value)) {
      monthPct = (value - num(monthAgo.value)!) / Math.abs(num(monthAgo.value)!) * 100;
      parts.push(`${signed(monthPct)}% from ${int(num(monthAgo.value)!)} on ${clean(monthAgo.date, 10)}`);
    }
  }
  return { name, line: `- ${name}: ${parts.join('; ')}`, monthPct };
}

/** `rates` is the freight-index payload; `stress` the listed-carrier payload. Either may be missing. */
export function buildFreightRates(rates: unknown, stress: unknown, input: DatasetBuildInput): string | null {
  const indices = isRow(rates) ? rows(rates.indices) : [];
  const carriers = isRow(stress) ? rows(stress.carriers) : [];
  if (indices.length === 0 && carriers.length === 0) return null;
  // "Container rates" names the two container indices; "dry bulk" the Baltic family.
  const aliases = (idx: Row) => `${clean(idx.name, 60)} ${clean(idx.indexId, 20)}`
    + `${/SCFI|CCFI/.test(clean(idx.indexId, 20)) ? ' container containers' : ''}${/^B[A-Z]{2,3}$/.test(clean(idx.indexId, 20)) ? ' dry bulk baltic' : ''}`;
  const { ordered } = namedFirst(indices, input.question, aliases);

  // The index payload can fail to load on its own. Its heading over no rows would read as "no index moved".
  const lines = indices.length === 0 ? [] : [
    `Freight-rate indices: the Baltic dry-bulk family (daily), the Shanghai container indices (SCFI and CCFI, weekly) and two US freight series (monthly). Each line gives the latest reading, the change from the reading before it and, for a daily or weekly index, from about a month earlier. ${snapshotLine(input.fetchedAt)}`.trim(),
  ];
  const readings = ordered.map(freightReading);
  lines.push(...readings.map((r) => r.line));
  // The rows lead with the index the question names, so the largest move is stated, not left to be read off.
  const moved = readings.filter((r): r is FreightReading & { monthPct: number } => r.monthPct !== null).sort((a, b) => b.monthPct - a.monthPct);
  if (moved.length >= 2) {
    const [top, bottom] = [moved[0]!, moved[moved.length - 1]!];
    lines.push(`Over about a month the largest rise is ${top.monthPct > 0 ? `${top.name} (${signed(top.monthPct)}%)` : 'none'}`
      + ` and the largest fall is ${bottom.monthPct < 0 ? `${bottom.name} (${signed(bottom.monthPct)}%)` : 'none'}.`);
  }
  if (carriers.length && isRow(stress)) {
    const score = num(stress.stressScore);
    const equities = `Listed shipping equities${score !== null ? `, shipping stress score ${Math.round(score)} of 100 (${clean(stress.stressLevel, 20) || 'unrated'})` : ''}: `
      + carriers.slice(0, 5).map((c) => `${clean(c.symbol, 8)} ${num(c.price) ?? '?'} (${signed(num(c.changePct) ?? 0, 2)}% today)`).join(', ')
      + '. BDRY is a dry-bulk freight futures fund, not the Baltic Dry Index itself.';
    // The indices are the block; the equities line joins only while it fits whole.
    if (indices.length === 0) lines.push(equities, snapshotLine(input.fetchedAt));
    else if (lines.join('\n').length + equities.length + 1 <= MAX_DATASET_BLOCK_CHARS) lines.push(equities);
  }
  return lines.filter(Boolean).join('\n');
}

// ── Capital flows ────────────────────────────────────────────────────────────

interface FlowRow {
  code: string;
  yearly: boolean;
  period: string;
  inflowState: string;
  outflowState: string;
  inflowZ: number | null;
  outflowZ: number | null;
  inflows: number | null;
  outflows: number | null;
  net: number | null;
  inflowsPctGdp: number | null;
  entry: Row;
}

function flowRow(code: string, entry: Row): FlowRow | null {
  const bop = isRow(entry.bop) ? entry.bop : null;
  if (!bop) return null;
  const state = isRow(bop.state) ? bop.state : {};
  const totals = isRow(bop.trailing4q) ? bop.trailing4q : isRow(bop.latestYear) ? bop.latestYear : {};
  return {
    code,
    // The seeder writes one year's totals, and no episode state, for a country that reports once a year.
    yearly: !isRow(bop.trailing4q) && isRow(bop.latestYear),
    period: clean(bop.latestPeriod, 10),
    inflowState: clean(state.inflow, 16),
    outflowState: clean(state.outflow, 16),
    inflowZ: num(state.inflowZ),
    outflowZ: num(state.outflowZ),
    inflows: num(totals.inflowsUsdBn),
    outflows: num(totals.outflowsUsdBn),
    net: num(totals.netUsdBn),
    inflowsPctGdp: num(totals.inflowsPctGdp),
    entry,
  };
}

function usdBn(n: number | null): string {
  return n === null ? 'not reported' : `${n < 0 ? '-' : ''}$${Math.abs(n).toFixed(Math.abs(n) >= 100 ? 0 : 1)} bn`;
}

function flowLine(r: FlowRow): string {
  // Both sides are named once either is flagged: beside "inflow stop" alone, an unflagged outflow z-score was read as an episode.
  const episodes = r.inflowState || r.outflowState ? `inflow ${r.inflowState || 'none'}, outflow ${r.outflowState || 'none'}` : '';
  const span = r.yearly ? `the year ${r.period || 'not given'}, yearly data` : `four quarters to ${r.period || 'a period not given'}`;
  return `- ${countryName(r.code)} (${span}): foreign inflows ${usdBn(r.inflows)}`
    + `${r.inflowsPctGdp !== null ? ` (${r.inflowsPctGdp.toFixed(1)}% of GDP)` : ''}, residents' outflows ${usdBn(r.outflows)}, net ${usdBn(r.net)}`
    + `${r.inflowZ !== null ? `; inflow z ${signed(r.inflowZ, 2)}` : ''}${r.outflowZ !== null ? `, outflow z ${signed(r.outflowZ, 2)}` : ''}`
    + `; episode: ${r.yearly ? 'not assessed for a country that reports yearly' : episodes || 'none'}`;
}

/** "Foreign holdings of its securities: +5.4% in 2025", or nothing when the entry has no holdings reading. */
function holdingsLine(entry: Row): string {
  const portfolio = isRow(entry.portfolio) ? entry.portfolio : {};
  const change = num(portfolio.changePct);
  return change === null ? '' : `Foreign holdings of its securities: ${signed(change)}% in ${num(portfolio.year) ?? 'the latest year'}`;
}

/** The lines under a country's totals: its latest period's inflows by type, and foreign holdings of its securities. */
function flowDetail(r: FlowRow): string[] {
  const bop = isRow(r.entry.bop) ? r.entry.bop : {};
  const series = rows(bop.series);
  const quarter = series[series.length - 1];
  const inflows = quarter && isRow(quarter.inflows) ? quarter.inflows : null;
  const byType = quarter && inflows
    ? `${r.yearly ? 'The year' : 'Latest quarter'} ${clean(quarter.period, 10)}, foreign inflows by type: direct investment ${usdBn(num(inflows.fdi))}, portfolio (stocks and bonds) ${usdBn(num(inflows.portfolio))}, loans and deposits ${usdBn(num(inflows.other))}`
    : '';
  return [byType, holdingsLine(r.entry)].filter(Boolean).map((line) => `  ${line}`);
}

/**
 * The block for a question that names up to four countries: every country's
 * totals, then each one's detail lines while they fit. The loader cuts a block
 * at the cap, and a country cut there would be lost without a word.
 */
function scopedFlowLines(head: readonly string[], pool: readonly FlowRow[], holdingsOnly: readonly string[]): string[] {
  const totals = pool.map(flowLine);
  const details = pool.map(flowDetail);
  const withDetail = details.filter((d) => d.length > 0).length;
  const left = (shown: number) => `The inflows by type and the foreign holdings are given for ${shown} of the ${withDetail} countries.`;
  const fixed = [...head, ...totals, ...holdingsOnly].join('\n').length;
  const fit = (reserve: number) => {
    let room = MAX_DATASET_BLOCK_CHARS - fixed - reserve;
    return details.map((d) => {
      const cost = d.reduce((sum, line) => sum + line.length + 1, 0);
      if (d.length === 0 || cost > room) return false;
      room -= cost;
      return true;
    });
  };
  // Room for the closing line is taken only when some detail has to go.
  let shown = fit(0);
  if (shown.filter(Boolean).length < withDetail) shown = fit(left(0).length + 1);
  const count = shown.filter(Boolean).length;
  return [
    ...head,
    ...pool.flatMap((_, i) => [totals[i]!, ...(shown[i] ? details[i]! : [])]),
    ...holdingsOnly,
    ...(count < withDetail ? [left(count)] : []),
  ];
}

export function buildCapitalFlows(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !isRow(data.countries)) return null;
  const all = Object.entries(data.countries).flatMap(([code, entry]) => (isRow(entry) ? flowRow(iso2(code), entry) ?? [] : []));
  if (all.length === 0) return null;
  const latest = isRow(data.latest) ? data.latest : {};
  const codes = input.scope ? scopeCodes(input.scope) : null;
  const pool = codes ? all.filter((r) => codes.has(r.code)) : all;
  const where = codes ? ` in ${scopeLabel(input.scope!)}` : '';
  // A country in scope the dataset holds only foreign holdings for: it has no flows, and it is not absent.
  const holdingsRows = codes ? Object.entries(data.countries).flatMap(([code, entry]) => {
    const holdings = isRow(entry) && !isRow(entry.bop) && codes.has(iso2(code)) ? holdingsLine(entry) : '';
    return holdings ? [{ code: iso2(code), line: `- ${countryName(iso2(code))}: no balance-of-payments flows in this dataset. ${holdings}` }] : [];
  }) : [];
  // The countries the question names come before a named region's members, and only they sit beside a region's flows.
  const namedCodes = new Set(input.scope?.countries.map((c) => c.code));
  const namedHoldings = holdingsRows.filter((row) => namedCodes.has(row.code)).slice(0, 4).map((row) => row.line);
  const holdingsOnly = [...namedHoldings, ...holdingsRows.filter((row) => !namedCodes.has(row.code)).map((row) => row.line)].slice(0, 4);

  const lines = [
    `Gross cross-border capital flows, excluding central-bank reserves, from IMF balance-of-payments data for ${all.length} countries. Latest quarter with wide coverage: ${clean(latest.bopQuarter, 10) || 'not given'}. Inflows are foreign money entering; a negative figure means foreigners took money out. Outflows are residents sending money abroad. ${snapshotLine(input.fetchedAt)}`.trim(),
    'An episode flags a year-on-year change in the four-quarter sum that is large against the country\'s own past five years (z is that change in standard deviations): inflows falling = "stop", inflows rising = "surge", outflows rising = "flight", outflows falling = "retrenchment". The data does not group countries as emerging or developed.',
  ];
  if (pool.length === 0) {
    lines.push(...(holdingsOnly.length ? holdingsOnly : [`No country${where} is in the dataset.`]));
    return lines.join('\n');
  }
  if (pool.length <= 4) return scopedFlowLines(lines, pool, holdingsOnly).join('\n');

  const named = (list: FlowRow[], z: (r: FlowRow) => number | null, cap: number) =>
    `${list.slice(0, cap).map((r) => `${countryName(r.code)} (z ${signed(z(r) ?? 0, 2)})`).join(', ') || 'none'}${list.length > cap ? `, and ${list.length - cap} more` : ''}`;
  const stops = pool.filter((r) => r.inflowState === 'stop').sort((a, b) => (a.inflowZ ?? 0) - (b.inflowZ ?? 0));
  const flights = pool.filter((r) => r.outflowState === 'flight').sort((a, b) => (b.outflowZ ?? 0) - (a.outflowZ ?? 0));
  const surges = pool.filter((r) => r.inflowState === 'surge').sort((a, b) => (b.inflowZ ?? 0) - (a.inflowZ ?? 0));
  const retrenchments = pool.filter((r) => r.outflowState === 'retrenchment').sort((a, b) => (a.outflowZ ?? 0) - (b.outflowZ ?? 0));
  const yearly = pool.filter((r) => r.yearly);
  const negative = (list: FlowRow[], cap: number) => list.filter((r) => (r.inflows ?? 0) <= -0.05).sort((a, b) => a.inflows! - b.inflows!)
    .slice(0, cap).map((r) => `${countryName(r.code)} ${usdBn(r.inflows)}`).join(', ');
  // A named country with no flows row has its own line and is not one of the countries counted, so the count's label leaves it out.
  const countedPlaces = codes ? scopeLabel({ ...input.scope!, countries: input.scope!.countries.filter((c) => pool.some((r) => r.code === c.code)) }) : '';
  const counted = countedPlaces ? ` in ${countedPlaces}` : '';
  const lists = (cap: number) => [
    yearly.length
      // Up to three yearly reporters are named: counted only, "1 reports yearly" was taken for the country the question asked about.
      ? `Of ${pool.length} countries${counted}, ${pool.length - yearly.length} report quarterly and are checked for an episode. ${yearly.length <= 3 ? yearly.map((r) => countryName(r.code)).join(', ') : yearly.length} ${yearly.length === 1 ? 'reports yearly and is' : 'report yearly and are'} not.`
      : `Of ${pool.length} countries${counted}:`,
    `Inflow stop (foreign capital pulling back): ${named(stops, (r) => r.inflowZ, cap)}.`,
    `Outflow flight (residents moving money out): ${named(flights, (r) => r.outflowZ, cap)}.`,
    `Inflow surge: ${named(surges, (r) => r.inflowZ, cap)}.`,
    `Outflow retrenchment (residents sending less money abroad): ${named(retrenchments, (r) => r.outflowZ, cap)}.`,
    `Foreign inflows negative over the four quarters: ${negative(pool.filter((r) => !r.yearly), Math.min(6, cap)) || 'none'}.`,
    ...(negative(yearly, 4) ? [`Foreign inflows negative over the latest year, yearly reporters: ${negative(yearly, Math.min(4, cap))}.`] : []),
    ...namedHoldings,
  ];
  const closing = `countries${counted} in detail. The lists above, not these rows, count every country in an episode`;
  // Each list names eight countries and counts the rest. With every list full they name fewer, so the closing line stays inside the cap.
  let cap = 8;
  const overCap = () => [...lines, ...lists(cap), ...shownOf(0, pool.length, closing)].join('\n').length > MAX_DATASET_BLOCK_CHARS;
  while (cap > 1 && overCap()) cap -= 1;
  lines.push(...lists(cap));
  // The rows behind the lists: the countries in a stop or a flight, then the largest by inflows.
  const flagged = [...stops, ...flights.filter((r) => !stops.includes(r))];
  const rest = pool.filter((r) => !flagged.includes(r)).sort((a, b) => Math.abs(b.inflows ?? 0) - Math.abs(a.inflows ?? 0));
  return fitRows(lines, [...flagged, ...rest].map(flowLine), closing, 5).join('\n');
}

// ── Central-bank policy rates ────────────────────────────────────────────────

export function buildPolicyRates(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !Array.isArray(data.rates)) return null;
  const all = rows(data.rates).filter((r) => num(r.rate) !== null);
  if (all.length === 0) return null;
  const codes = input.scope ? scopeCodes(input.scope) : null;
  // The euro area has no ISO country code: "ECB" and "euro" name it.
  const { ordered } = namedFirst(
    [...all.filter((r) => codes?.has(iso2(r.countryCode))), ...all.filter((r) => !codes?.has(iso2(r.countryCode)))],
    input.question,
    (r) => `${clean(r.centralBank, 50)} ${clean(r.countryName, 40)}${iso2(r.countryCode) === 'XM' ? ' ecb euro eurozone european' : ''}`,
  );
  const lines = [
    `Central-bank policy rates for ${all.length} economies, as the Bank for International Settlements publishes them: one headline rate per central bank, by month. The dataset does not carry a bank's other rates (deposit, lending or refinancing) separately. ${snapshotLine(input.fetchedAt)}`.trim(),
  ];
  for (const r of ordered) {
    const rate = num(r.rate)!;
    // The seeder repeats the rate as `previousRate` when it read one month, and `previousDate` is empty then. Saying
    // nothing was not enough: answers then called the rate unchanged, so the line says no change can be read.
    const single = 'previousDate' in r && !clean(r.previousDate, 10);
    const previous = single ? null : num(r.previousRate);
    lines.push(`- ${clean(r.centralBank, 50) || 'Central bank'} (${clean(r.countryName, 40)}): ${rate}% as of ${clean(r.date, 10) || 'date not given'}`
      + (single ? '. BIS has published no later month for it, and no earlier month was read, so whether the rate changed is not known.'
        : previous === null ? '' : previous === rate ? ', unchanged from the month before' : `, ${rate > previous ? 'up' : 'down'} from ${previous}% the month before`));
  }
  if (codes && !all.some((r) => codes.has(iso2(r.countryCode)))) lines.push(`No central bank of ${scopeLabel(input.scope!)} is in the dataset.`);
  return lines.join('\n');
}

// ── Fear & Greed ─────────────────────────────────────────────────────────────

export function buildFearGreed(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !isRow(data.composite) || num(data.composite.score) === null) return null;
  const composite = data.composite;
  const previous = num(composite.previous);
  const header = isRow(data.headerMetrics) ? data.headerMetrics : {};
  const metric = (key: string) => (isRow(header[key]) ? header[key] as Row : {});
  const lines = [
    `World Monitor's Fear & Greed composite for US markets: ${Math.round(num(composite.score)!)} of 100, "${clean(composite.label, 20) || 'unlabelled'}"${/neutral/i.test(clean(composite.label, 20)) ? ', neither fear nor greed' : ''}${previous !== null ? ` (previous reading ${Math.round(previous)})` : ''}. 0 is extreme fear, 100 extreme greed. It blends ten categories and is not the CNN index. Computed ${clean(data.timestamp, 16).replace('T', ' ') || utcDay(input.fetchedAt)} UTC.`,
  ];
  const cnn = metric('cnnFearGreed');
  if (num(cnn.value) !== null) lines.push(`CNN Fear & Greed, a separate index that is one of its inputs: ${Math.round(num(cnn.value)!)}${clean(cnn.label, 20) ? `, "${clean(cnn.label, 20)}"` : ''}.`);
  const categories = isRow(data.categories) ? Object.entries(data.categories).filter((e): e is [string, Row] => isRow(e[1]) && num(e[1].score) !== null) : [];
  if (categories.length) {
    lines.push(`Category scores that make up the composite (0 fear to 100 greed): ${categories
      .sort((a, b) => num(a[1].score)! - num(b[1].score)!)
      .map(([name, c]) => `${clean(name.replace(/([a-z])([A-Z])/g, '$1 $2').toLowerCase(), 20)} ${Math.round(num(c.score)!)}`).join(', ')}.`);
  }
  const readings = [
    num(metric('vix').value) !== null ? `VIX ${num(metric('vix').value)}` : '',
    num(metric('hySpread').value) !== null ? `high-yield credit spread ${num(metric('hySpread').value)} percentage points` : '',
    num(metric('pctAbove200d').value) !== null ? `${num(metric('pctAbove200d').value)}% of S&P 500 stocks above their 200-day average` : '',
    num(metric('aaiBull').value) !== null && num(metric('aaiBear').value) !== null ? `AAII survey ${num(metric('aaiBull').value)}% bullish, ${num(metric('aaiBear').value)}% bearish` : '',
  ].filter(Boolean);
  if (readings.length) lines.push(`Inputs: ${readings.join('; ')}.`);
  return lines.join('\n');
}

// ── Government debt ──────────────────────────────────────────────────────────

const ISO3_TO_ISO2 = new Map(Object.entries(ISO2_TO_ISO3 as Record<string, string>).map(([two, three]) => [three, two]));

function usdAmount(n: number): string {
  const abs = Math.abs(n);
  if (abs >= 1e12) return `$${(n / 1e12).toFixed(2)} trillion`;
  if (abs >= 1e9) return `$${(n / 1e9).toFixed(1)} billion`;
  return `$${int(n / 1e6)} million`;
}

export function buildGovernmentDebt(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !Array.isArray(data.entries)) return null;
  const all = rows(data.entries)
    .map((e) => ({ e, code: ISO3_TO_ISO2.get(clean(e.iso3, 3).toUpperCase()) ?? '', ratio: num(e.debtToGdp) }))
    .filter((r): r is { e: Row; code: string; ratio: number } => r.code !== '' && r.ratio !== null)
    .sort((a, b) => b.ratio - a.ratio);
  if (all.length === 0) return null;
  const codes = input.scope ? scopeCodes(input.scope) : null;
  const listed = codes ? all.filter((r) => codes.has(r.code)) : all;
  const line = (r: (typeof all)[number]) => {
    const debt = num(r.e.debtUsd);
    // `annualGrowth` is the percent change in the ratio itself; zero also stands for "no prior year".
    const growth = num(r.e.annualGrowth);
    const prior = growth && growth > -100 ? r.ratio / (1 + growth / 100) : null;
    return `- ${countryName(r.code)}: ${r.ratio.toFixed(1)}% of GDP${prior !== null ? `, ${growth! > 0 ? 'up' : 'down'} from ${prior.toFixed(1)}% a year earlier` : ''}`
      + `${debt !== null ? `, about ${usdAmount(debt)}` : ''}`
      + ` (rank ${all.indexOf(r) + 1} of ${all.length}; ${clean(r.e.source, 50) || 'source not given'})`;
  };
  // The seeder anchors the United States figure to the Treasury's own total and says so in the row's source.
  const treasury = all.some((r) => r.code === 'US' && /treasury/i.test(clean(r.e.source, 50)));
  const lines = [
    `General government gross debt for ${all.length} countries, as a share of GDP, from the IMF World Economic Outlook. The dollar figure is a running estimate from that ratio, not a reported number${treasury ? ', except for the United States, where it runs from the Treasury\'s reported total' : ''}. ${snapshotLine(input.fetchedAt)}`.trim(),
  ];
  if (codes && listed.length === 0) {
    lines.push(`The dataset has no row for ${scopeLabel(input.scope!)}.`);
    return lines.join('\n');
  }
  return fitRows(lines, listed.map(line), codes ? `countries in ${scopeLabel(input.scope!)}, highest debt ratio first` : 'countries, highest debt ratio first', 12).join('\n');
}

// ── Country macro indicators ─────────────────────────────────────────────────

interface MacroIndicator { key: string; part: 0 | 1 | 2; label: string; words: readonly string[]; format: (n: number) => string }

const pct = (n: number) => `${n.toFixed(1)}%`;
const COUNTRY_MACRO_INDICATORS: readonly MacroIndicator[] = [
  { key: 'inflationPct', part: 0, label: 'inflation, annual average', words: ['inflation', 'prices', 'cpi'], format: pct },
  { key: 'realGdpGrowthPct', part: 1, label: 'real GDP growth', words: ['growth', 'gdp', 'growing', 'recession', 'economy'], format: pct },
  { key: 'unemploymentPct', part: 2, label: 'unemployment', words: ['unemployment', 'jobless', 'jobs'], format: pct },
  { key: 'currentAccountPct', part: 0, label: 'current account, share of GDP', words: ['current account'], format: pct },
  { key: 'gdpPerCapitaUsd', part: 1, label: 'GDP per person', words: ['per capita', 'per person'], format: (n) => `$${int(n)}` },
];

/** The year one indicator's figure is for: its own period when the payload gives one, else the row's. */
function macroYear(entry: Row, key: string): number | null {
  return (isRow(entry.periods) ? num(entry.periods[key]) : null) ?? num(entry.year);
}

function countryMacroLine(code: string, parts: readonly Row[]): string | null {
  const read = COUNTRY_MACRO_INDICATORS.flatMap((ind) => {
    const entry = isRow(parts[ind.part]![code]) ? parts[ind.part]![code] as Row : {};
    const value = num(entry[ind.key]);
    return value === null ? [] : [{ text: `${ind.label} ${ind.format(value)}`, year: macroYear(entry, ind.key) }];
  });
  if (read.length === 0) return null;
  const macroEntry = isRow(parts[0]![code]) ? parts[0]![code] as Row : null;
  const endOfPeriod = macroEntry ? num(macroEntry.cpiEopPct) : null;
  if (endOfPeriod !== null) read.push({ text: `inflation at year end ${pct(endOfPeriod)}`, year: macroYear(macroEntry!, 'cpiEopPct') });
  const years = new Set(read.map((v) => v.year));
  // One year for the whole row goes beside the country; mixed years go beside each figure.
  const shared = years.size === 1 ? read[0]!.year : null;
  const values = read.map((v) => (years.size === 1 ? v.text : `${v.text} (${v.year ?? 'year not given'})`));
  return `- ${countryName(code)}${years.size === 1 ? ` (${shared ?? 'year not given'})` : ''}: ${values.join('; ')}`;
}

/** `macro`, `growth` and `labor` are the three IMF payloads; any may be missing. */
export function buildCountryMacro(macro: unknown, growth: unknown, labor: unknown, input: DatasetBuildInput): string | null {
  const parts = [macro, growth, labor].map((p) => (isRow(p) && isRow(p.countries) ? p.countries : {}));
  const known = new Set(parts.flatMap((p) => Object.keys(p)));
  if (known.size === 0) return null;
  const codes = input.scope ? scopeCodes(input.scope) : null;
  const lines = [
    `Annual macro indicators for ${known.size} countries from the IMF World Economic Outlook. Each figure is for the year shown; the current year is an IMF estimate, not a monthly reading. ${snapshotLine(input.fetchedAt)}`.trim(),
  ];
  const inScope = codes ? [...codes].filter((code) => known.has(code)) : [];
  if (codes && inScope.length === 0) {
    lines.push(`The dataset has no row for ${scopeLabel(input.scope!)}.`);
    return lines.join('\n');
  }
  if (codes && inScope.length <= 6) return [...lines, ...inScope.flatMap((code) => countryMacroLine(code, parts) ?? [])].join('\n');
  // No country, or a whole region: rank by the indicator the question names.
  // The longest phrase the question holds wins: "GDP per capita" is not a question about GDP growth.
  const indicator = COUNTRY_MACRO_INDICATORS
    .flatMap((ind) => ind.words.filter((w) => input.question.includes(` ${w} `)).map((word) => ({ ind, word })))
    .sort((a, b) => b.word.length - a.word.length)[0]?.ind ?? COUNTRY_MACRO_INDICATORS[0]!;
  const ranked = (codes ? inScope : [...known])
    .flatMap((code) => {
      const entry = parts[indicator.part]![code];
      const value = isRow(entry) ? num(entry[indicator.key]) : null;
      return value === null ? [] : [{ code, value, year: isRow(entry) ? macroYear(entry, indicator.key) : null }];
    })
    .sort((a, b) => b.value - a.value);
  lines.push(`Ranked by ${indicator.label}${codes ? ` in ${scopeLabel(input.scope!)}` : ''}, highest first:`);
  const shown = fitRows(lines, ranked.map((r) => `- ${countryName(r.code)}: ${indicator.format(r.value)} (${r.year ?? 'year not given'})`), 'countries, highest first', 10);
  const lowest = ranked.slice(-3).reverse();
  return [...shown, ...(ranked.length > 13 ? [`Lowest: ${lowest.map((r) => `${countryName(r.code)} ${indicator.format(r.value)}`).join(', ')}.`] : [])].join('\n');
}

// ── Reddit ───────────────────────────────────────────────────────────────────

export function buildRedditPosts(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !Array.isArray(data.posts)) return null;
  const posts = rows(data.posts).filter((p) => clean(p.title, 200));
  if (posts.length === 0) return null;
  const subreddits = [...new Set(posts.map((p) => clean(p.subreddit, 30)).filter(Boolean))];
  const byVelocity = [...posts].sort((a, b) => (num(b.velocityScore) ?? 0) - (num(a.velocityScore) ?? 0));
  const { ordered, named } = namedFirst(byVelocity, input.question, (p) => clean(p.title, 200));
  const lines = [
    `The ${posts.length} fastest-rising Reddit posts World Monitor holds, all from ${subreddits.map((s) => `r/${s}`).join(' and ')}. It follows a short list of news subreddits, not all of Reddit. Ranked by a velocity score that favours recent, well-upvoted posts. It is what Reddit users are upvoting, not a measure of what is happening. ${snapshotLine(num(data.fetchedAt) ?? input.fetchedAt)}`.trim(),
  ];
  if (named) lines.push(`${named} of the ${posts.length} share a word with the question and lead the list.`);
  const postLines = ordered.map((p) => `- r/${clean(p.subreddit, 30)}: ${clean(p.title, 150)} (${int(num(p.score) ?? 0)} points, ${int(num(p.numComments) ?? 0)} comments, posted ${utcMinute(num(p.createdAt))})`);
  return fitRows(lines, postLines, 'posts, fastest-rising first', 10).join('\n');
}

// ── Tech events ──────────────────────────────────────────────────────────────

/** Words nearly every event title or question about events carries, so they single nothing out. */
const TECH_EVENT_GENERIC_WORDS = [
  'tech', 'technology', 'event', 'events', 'conference', 'conferences', 'summit', 'summits', 'meetup', 'meetups', 'coming', 'upcoming',
  'next', 'month', 'week', 'year', 'major', 'big', 'biggest', 'industry', 'calendar', 'happening', 'scheduled', 'free', 'online', 'dev', 'developer',
];

export function buildTechEvents(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !Array.isArray(data.events)) return null;
  const today = utcDay(input.nowMs);
  const events = rows(data.events).filter((e) => typeof e.startDate === 'string' && clean(e.title, 120));
  const upcoming = events
    .filter((e) => String(e.endDate ?? e.startDate) >= today)
    .sort((a, b) => (String(a.startDate) < String(b.startDate) ? -1 : String(a.startDate) > String(b.startDate) ? 1 : 0));
  if (events.length === 0) return null;
  // Techmeme lists the industry's major conferences and earnings; dev.events adds local meetups.
  const major = upcoming.filter((e) => clean(e.source, 20) === 'techmeme');
  const { ordered, named } = namedFirst([...major, ...upcoming.filter((e) => !major.includes(e))], input.question, (e) => `${clean(e.title, 120)} ${clean(e.location, 60)}`, TECH_EVENT_GENERIC_WORDS);
  const lines = [
    `Technology conferences and earnings dates: ${upcoming.length} upcoming or under way as of ${today}, ${major.length} of them from Techmeme's calendar of major events and the rest developer meetups. ${snapshotLine(input.fetchedAt)}`.trim(),
  ];
  if (upcoming.length === 0) {
    lines.push('None of the listed events is still to come.');
    return lines.join('\n');
  }
  const eventLines = ordered.map((e) => {
    const start = clean(e.startDate, 10);
    const end = clean(e.endDate, 10);
    return `- ${clean(e.title, 90)} (${clean(e.type, 20) || 'event'}): ${start}${end && end !== start ? ` to ${end}` : ''}${clean(e.location, 50) ? `, ${clean(e.location, 50)}` : ''}`;
  });
  return fitRows(lines, eventLines, named ? 'events, those the question names first' : 'events, major ones first, then by date', 14).join('\n');
}

// ── Cross-border arrivals ────────────────────────────────────────────────────

const FLOW_KIND: Record<string, string> = { outflow: 'people who have left', return: 'people who have returned', arrival: 'arrivals', death: 'dead or missing' };

/** How a flow's total was counted. The seeder sums a "monthly" flow from 1 January and keeps each month beside it. */
function flowSpan(flow: Row): string {
  const measure = clean(flow.measure, 12);
  const asOf = clean(flow.asOf, 10) || 'date not given';
  if (measure === 'stock') return `in total, a count of people now registered, not a daily or monthly flow, as of ${asOf}`;
  if (measure !== 'monthly') return `(${measure || 'period not given'} count), as of ${asOf}`;
  // months[0] is the current, partial month.
  const lastFull = rows(flow.months)[1];
  const year = /^\d{4}/.exec(asOf)?.[0];
  return `since 1 January${year ? ` ${year}` : ''}, a year-to-date count, not one month's`
    + `${lastFull && num(lastFull.individuals) !== null ? `; ${int(num(lastFull.individuals)!)} in ${clean(lastFull.month, 7)}, the latest full month` : ''}; as of ${asOf}`;
}

/** `named` hosts lead, so a country the question asks about is not cut with the smaller ones. */
function flowLines(flow: Row, hosts: number, named: ReadonlySet<string>): string[] {
  const total = num(flow.total);
  const countries = rows(flow.countries).sort((a, b) =>
    Number(named.has(iso2(b.iso2))) - Number(named.has(iso2(a.iso2))) || (num(b.individuals) ?? 0) - (num(a.individuals) ?? 0));
  const head = `  ${clean(flow.label, 70) || FLOW_KIND[clean(flow.kind, 12)] || 'Flow'}: ${total !== null ? int(total) : 'total not given'} ${flowSpan(flow)}.`;
  const hostText = countries.slice(0, hosts).map((c) => {
    const change = isRow(c.change) ? c.change : null;
    const delta = change ? num(change.delta) : null;
    return `${clean(c.country, 30)} ${int(num(c.individuals) ?? 0)} (${clean(c.date, 10)}${delta !== null ? `, ${delta >= 0 ? '+' : ''}${int(delta)} since ${clean(change!.since, 10)}` : ''})`;
  }).join('; ');
  const by = clean(flow.measure, 12) === 'monthly' ? 'By country, year to date' : 'By country';
  return hostText ? [head, `  ${by}: ${hostText}${countries.length > hosts ? `; and ${countries.length - hosts} more` : ''}.`] : [head];
}

export function buildCrossBorderArrivals(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !Array.isArray(data.situations)) return null;
  const all = rows(data.situations);
  if (all.length === 0) return null;
  // A question often names the people and not the place ("How many Iranians have
  // crossed?"), and the place resolver leaves a demonym alone. An origin whose
  // people the question names counts as named. The longest name is read first,
  // so "South Sudanese" is not also read as "Sudanese".
  const origins = [...new Set(all.flatMap((s) => [iso2(s.origin), ...rows(s.flows).map((f) => iso2(f.origin))]).filter(Boolean))];
  const peoples = origins.flatMap((code) => countryMentionTerms(code).demonyms.map((name) => ({ code, phrase: ` ${normalizePhrase(name)} ` })))
    .sort((a, b) => b.phrase.length - a.phrase.length);
  const people = new Set<string>();
  let unread = input.question;
  for (const { code, phrase } of peoples) {
    if (!unread.includes(phrase)) continue;
    people.add(code);
    unread = unread.split(phrase).join('  ');
  }
  const placeCodes = input.scope ? scopeCodes(input.scope) : null;
  const codes = placeCodes || people.size ? new Set([...(placeCodes ?? []), ...people]) : null;
  const named = [input.scope ? scopeLabel(input.scope) : '', ...[...people].filter((code) => !placeCodes?.has(code)).map(countryName)].filter(Boolean).join(', ');
  // A regional situation has no origin of its own: each of its flows names where people left.
  const leaves = (f: Row) => codes !== null && codes.has(iso2(f.origin));
  const startsIn = (s: Row) => codes !== null && (codes.has(iso2(s.origin)) || rows(s.flows).some(leaves));
  const peopleLeave = (s: Row) => people.has(iso2(s.origin)) || rows(s.flows).some((f) => people.has(iso2(f.origin)));
  const touches = (s: Row) => codes !== null
    && (startsIn(s) || rows(s.flows).some((f) => rows(f.countries).some((c) => codes.has(iso2(c.iso2)))));
  const matched = codes ? all.filter(touches) : [];
  const lines = [
    `Cross-border displacement in ${all.length} situations the UN refugee agency (UNHCR) reports on its Operational Data Portal: people who have crossed a border, by the country now hosting them. ${snapshotLine(input.fetchedAt)}`.trim(),
  ];
  const summary = (s: Row) => {
    const flow = rows(s.flows)[0];
    return `${clean(s.name, 60)}${flow && num(flow.total) !== null ? ` ${int(num(flow.total)!)}` : ''}${s.accelerating === true ? ' (accelerating)' : ''}`;
  };
  if (codes && matched.length === 0) {
    lines.push(`No tracked situation involves ${named}. Tracked: ${all.map((s) => clean(s.name, 60)).join('; ')}.`);
    return lines.join('\n');
  }
  if (!codes) {
    lines.push(`Situations, with the people counted in each one's main flow: ${all.map(summary).join('; ')}.`);
    return lines.join('\n');
  }
  // The situation the named people leave leads, then one that starts in a named country; one that only hosts it follows.
  const rank = (s: Row) => (peopleLeave(s) ? 2 : startsIn(s) ? 1 : 0);
  const ordered = [...matched].sort((a, b) => rank(b) - rank(a));
  const blocks = ordered.map((s) => [
    `- ${clean(s.name, 60)}${s.accelerating === true ? ' (accelerating)' : ''}:`,
    ...rows(s.flows).sort((a, b) => Number(leaves(b)) - Number(leaves(a))).slice(0, 2).flatMap((flow) => flowLines(flow, 4, codes)),
  ].join('\n'));
  return fitRows(lines, blocks, `situations involving ${named}`, 3).join('\n');
}

// ── Radiation ────────────────────────────────────────────────────────────────

export function buildRadiation(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !Array.isArray(data.observations)) return null;
  const all = rows(data.observations).filter((o) => num(o.value) !== null);
  if (all.length === 0) return null;
  const severity = (o: Row) => enumWord(o.severity, 'RADIATION_SEVERITY_');
  const flagged = all.filter((o) => severity(o) !== 'normal');
  const scopeNames = input.scope ? new Set([...scopeCodes(input.scope)].map((code) => countryName(code))) : null;
  const inScope = scopeNames ? all.filter((o) => scopeNames.has(clean(o.country, 40))) : [];
  const lines = [
    `Ambient radiation dose rate at ${all.length} monitoring sites (US EPA RadNet and Safecast), each against that site's own baseline. This is a short list of sites, not coverage of every country or of any nuclear plant. ${snapshotLine(num(data.fetchedAt) ?? input.fetchedAt)}`.trim(),
    flagged.length
      ? `${flagged.length} of ${all.length} sites read above their baseline: ${flagged.map((o) => `${clean(o.locationName, 40)} (${severity(o)})`).join(', ')}. The rest are normal.`
      : `All ${all.length} sites read normal against their baseline.`,
    `Sites by country: ${tally(countBy(all, (o) => clean(o.country, 40) || 'country not given'), 8)}.`,
  ];
  if (scopeNames && inScope.length === 0) {
    lines.push(`No monitored site is in ${scopeLabel(input.scope!)}, so the dataset says nothing about radiation there. Sites: ${[...new Set(all.map((o) => `${clean(o.locationName, 40)}, ${clean(o.country, 40)}`))].join('; ')}.`);
    return lines.join('\n');
  }
  const siteLines = (scopeNames ? inScope : [...flagged, ...all.filter((o) => !flagged.includes(o))]).map((o) => {
    const baseline = num(o.baselineValue);
    const z = o.zScoreAvailable === true ? num(o.zScore) : null;
    return `- ${clean(o.locationName, 40)}, ${clean(o.country, 40)}: ${num(o.value)} ${clean(o.unit, 10)}${baseline !== null ? `, baseline ${baseline}` : ''}`
      + `, ${severity(o) || 'unrated'}${z !== null ? ` (z ${signed(z, 2)})` : ''}, ${enumWord(o.freshness, 'RADIATION_FRESHNESS_') || 'age unknown'} reading of ${utcMinute(num(o.observedAt))}, ${enumWord(o.confidence, 'RADIATION_CONFIDENCE_') || 'unrated'} confidence`;
  });
  return fitRows(lines, siteLines, 'sites', 12).join('\n');
}

// ── Temporal anomalies ───────────────────────────────────────────────────────

const TEMPORAL_TYPE_NAMES: Record<string, string> = {
  news: 'news volume', satellite_fires: 'satellite fire detections', military_flights: 'military flights', vessels: 'vessel counts', ais_gaps: 'vessel tracking gaps',
};

export function buildTemporalAnomalies(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !Array.isArray(data.anomalies)) return null;
  const anomalies = rows(data.anomalies).sort((a, b) => Math.abs(num(b.zScore) ?? 0) - Math.abs(num(a.zScore) ?? 0));
  const tracked = (Array.isArray(data.trackedTypes) ? data.trackedTypes : []).map((t) => TEMPORAL_TYPE_NAMES[String(t)] ?? clean(t, 30).replace(/_/g, ' ')).filter(Boolean);
  const computed = clean(data.computedAt, 16).replace('T', ' ');
  const lines = [
    `Worldwide activity counts compared with the usual level for the same weekday and month, for: ${tracked.join(', ') || 'the tracked activity types'}. One count per type for the whole world, not per country. Computed ${computed ? `${computed} UTC` : utcMinute(input.fetchedAt)}.`,
  ];
  if (anomalies.length === 0) {
    lines.push('No count is flagged right now. A type is checked only once it has enough history for the same weekday and month, and this dataset does not say which types have it, so an empty list does not show that activity is normal. It covers only the activity types listed, not everything in World Monitor.');
    return lines.join('\n');
  }
  lines.push(`${anomalies.length} flagged:`);
  const anomalyLines = anomalies.map((a) => {
    const type = clean(a.type, 30);
    const region = clean(a.region, 40);
    const usual = num(a.expectedCount) ?? 0;
    const multiplier = num(a.multiplier);
    // The producer stores the distance from usual without its sign; the two counts carry the direction.
    const distance = num(a.zScore);
    return `- ${TEMPORAL_TYPE_NAMES[type] ?? type.replace(/_/g, ' ')}${region && region !== 'global' ? `, ${region}` : ''}: ${int(num(a.currentCount) ?? 0)} against a usual ${int(usual)}`
      + `${multiplier !== null && usual > 0 ? `, ${Number(multiplier.toFixed(2))} times usual` : ''}${distance !== null ? `, ${Math.abs(distance).toFixed(1)} standard deviations from usual` : ''}, ${clean(a.severity, 20) || 'unrated'} severity`;
  });
  return fitRows(lines, anomalyLines, 'flagged counts, furthest from usual first', 10).join('\n');
}

// ── Blocks only the router loads ─────────────────────────────────────────────

const WEATHER_ALERTS: DatasetBlockDefinition = {
  id: 'weatherAlerts',
  label: 'WeatherAlerts',
  title: 'Weather Alerts',
  panels: [],
  layers: ['weather'],
  keys: () => ['weather:alerts:v1'],
  build: ([data], input) => buildWeatherAlerts(data, input),
};

const CLIMATE_ANOMALIES: DatasetBlockDefinition = {
  id: 'climateAnomalies',
  label: 'Climate',
  title: 'Climate Anomalies',
  panels: ['climate'],
  layers: ['climate'],
  keys: () => ['climate:anomalies:v2'],
  build: ([data], input) => buildClimateAnomalies(data, input),
};

const AIR_QUALITY: DatasetBlockDefinition = {
  id: 'airQuality',
  label: 'AirQuality',
  title: 'Air Quality',
  panels: [],
  layers: [],
  keys: () => ['health:air-quality:v1'],
  build: ([data], input) => buildAirQuality(data, input),
};

const RESERVOIR_LEVELS: DatasetBlockDefinition = {
  id: 'reservoirLevels',
  label: 'Reservoirs',
  title: 'Reservoir Levels',
  panels: ['reservoir-levels'],
  layers: ['reservoirLevels'],
  keys: () => ['climate:reservoir-levels:v1'],
  build: ([data], input) => buildReservoirLevels(data, input),
};

const CYCLONE_BULLETINS: DatasetBlockDefinition = {
  id: 'cycloneBulletins',
  label: 'MarineBulletins',
  title: 'India Cyclone and Marine Bulletins',
  panels: [],
  layers: ['weather'],
  keys: () => ['weather:imd-cyclone-marine:v1'],
  build: ([data], input) => buildCycloneBulletins(data, input),
};

const FREIGHT_RATES: DatasetBlockDefinition = {
  id: 'freightRates',
  label: 'Freight',
  title: 'Freight Rates',
  panels: ['supply-chain'],
  layers: [],
  keys: () => ['supply_chain:shipping:v2', 'supply_chain:shipping_stress:v1'],
  parts: ['freight-rate indices', 'listed shipping equities'],
  build: ([rates, stress], input) => buildFreightRates(rates, stress, input),
};

const CAPITAL_FLOWS: DatasetBlockDefinition = {
  id: 'capitalFlows',
  label: 'CapitalFlows',
  title: 'Capital Flows',
  panels: [],
  layers: [],
  keys: () => ['economic:capital-flows:v1'],
  build: ([data], input) => buildCapitalFlows(data, input),
};

const POLICY_RATES: DatasetBlockDefinition = {
  id: 'policyRates',
  label: 'PolicyRates',
  title: 'Central Bank Policy Rates',
  panels: ['centralbanks'],
  layers: [],
  keys: () => ['economic:bis:policy:v1'],
  build: ([data], input) => buildPolicyRates(data, input),
};

const FEAR_GREED: DatasetBlockDefinition = {
  id: 'fearGreed',
  label: 'FearGreed',
  title: 'Fear & Greed',
  panels: ['fear-greed'],
  layers: [],
  keys: () => ['market:fear-greed:v1'],
  build: ([data], input) => buildFearGreed(data, input),
};

const GOVERNMENT_DEBT: DatasetBlockDefinition = {
  id: 'governmentDebt',
  label: 'GovernmentDebt',
  title: 'Government Debt',
  panels: ['national-debt'],
  layers: [],
  keys: () => ['economic:national-debt:v1'],
  build: ([data], input) => buildGovernmentDebt(data, input),
};

const COUNTRY_MACRO: DatasetBlockDefinition = {
  id: 'countryMacro',
  label: 'CountryMacro',
  title: 'Country Macro Indicators',
  panels: [],
  layers: [],
  keys: () => ['economic:imf:macro:v2', 'economic:imf:growth:v1', 'economic:imf:labor:v1'],
  parts: ['inflation and current account', 'GDP growth', 'unemployment'],
  build: ([macro, growth, labor], input) => buildCountryMacro(macro, growth, labor, input),
};

const REDDIT_POSTS: DatasetBlockDefinition = {
  id: 'redditPosts',
  label: 'Reddit',
  title: 'Reddit Top Posts',
  panels: ['social-velocity'],
  layers: [],
  keys: () => ['intelligence:social:reddit:v1'],
  build: ([data], input) => buildRedditPosts(data, input),
};

const TECH_EVENTS: DatasetBlockDefinition = {
  id: 'techEvents',
  label: 'TechEvents',
  title: 'Tech Events',
  panels: ['events'],
  layers: ['techEvents'],
  keys: () => ['research:tech-events-bootstrap:v1'],
  build: ([data], input) => buildTechEvents(data, input),
};

const CROSS_BORDER_ARRIVALS: DatasetBlockDefinition = {
  id: 'crossBorderArrivals',
  label: 'BorderCrossings',
  title: 'Cross-Border Displacement',
  panels: ['displacement'],
  layers: ['displacement'],
  keys: () => ['displacement:cross-border:v1'],
  build: ([data], input) => buildCrossBorderArrivals(data, input),
};

const RADIATION: DatasetBlockDefinition = {
  id: 'radiation',
  label: 'Radiation',
  title: 'Radiation Readings',
  panels: ['radiation-watch'],
  layers: ['radiationWatch'],
  keys: () => ['radiation:observations:v1'],
  build: ([data], input) => buildRadiation(data, input),
};

const TEMPORAL_ANOMALIES: DatasetBlockDefinition = {
  id: 'temporalAnomalies',
  label: 'Anomalies',
  title: 'Activity Anomalies',
  panels: [],
  layers: [],
  keys: () => ['temporal:anomalies:v1'],
  build: ([data], input) => buildTemporalAnomalies(data, input),
};

// ── World grain stocks ───────────────────────────────────────────────────────

const FOOD_COMMODITIES: ReadonlyArray<{ id: string; label: string; phrases: readonly string[] }> = [
  { id: 'wheat', label: 'Wheat', phrases: ['wheat'] },
  { id: 'corn', label: 'Corn', phrases: ['corn', 'maize'] },
  { id: 'rice', label: 'Rice', phrases: ['rice'] },
  { id: 'soybeans', label: 'Soybeans', phrases: ['soybeans', 'soybean', 'soy'] },
  { id: 'barley', label: 'Barley', phrases: ['barley'] },
  { id: 'palmOil', label: 'Palm oil', phrases: ['palm oil'] },
];

/** `1000 MT` figures as million tonnes. */
function millionTonnes(thousandTonnes: number): string {
  return `${(thousandTonnes / 1000).toFixed(1)} Mt`;
}

export function buildFoodStocks(data: unknown, input: DatasetBuildInput): string | null {
  // The seeder files USDA rows under USDA's own two-letter country codes, which are not ISO codes
  // (CH is China, RS is Russia), so a country row read by ISO code can be another country's (#12128).
  // The world row has no such key.
  const world = isRow(data) && isRow(data[FOOD_STOCKS_WORLD_KEY]) && isRow((data[FOOD_STOCKS_WORLD_KEY] as Row).commodities)
    ? (data[FOOD_STOCKS_WORLD_KEY] as Row).commodities as Row
    : null;
  if (!world) return null;
  const listed = FOOD_COMMODITIES.filter((c) => isRow(world[c.id]) && num((world[c.id] as Row).endingStocks) !== null);
  if (listed.length === 0) return null;
  const named = listed.filter((c) => c.phrases.some((p) => input.question.includes(` ${p} `)));
  const years = [...new Set(listed.map((c) => clean((world[c.id] as Row).marketingYear, 9)).filter(Boolean))];

  const lines = [
    `World balance of ${listed.length} crops from the USDA's Production, Supply and Distribution estimates, for marketing year ${years.join(' or ') || 'not given'}. A marketing year runs from one harvest to the next, not January to December, and the figures are forecasts the USDA revises each month. Mt is million tonnes. ${snapshotLine(input.fetchedAt)}`.trim(),
    'Stocks-to-use is the stock left at the end of the marketing year as a share of one year\'s consumption.',
  ];
  for (const c of [...named, ...listed.filter((c) => !named.includes(c))]) {
    const row = world[c.id] as Row;
    const ratio = num(row.stocksToUseRatio);
    const production = num(row.production);
    const use = num(row.consumption);
    const trade = num(row.exports);
    lines.push(`- ${c.label}: ending stocks ${millionTonnes(num(row.endingStocks)!)}`
      + `${ratio !== null ? `, stocks-to-use ${(ratio * 100).toFixed(1)}%` : ''}`
      + `${production !== null ? `; production ${millionTonnes(production)}` : ''}`
      + `${use !== null ? `, consumption ${millionTonnes(use)}` : ''}`
      + `${trade !== null ? `, traded across borders ${millionTonnes(trade)}` : ''}`);
  }
  lines.push(`These are world totals only${input.scope ? `: there is no figure here for ${scopeLabel(input.scope)}` : ', not any one country\'s stocks'}. They cover one marketing year, so they cannot show a change from the year before.`);
  return lines.join('\n');
}

// ── Mineral production ───────────────────────────────────────────────────────

const MINERAL_PHRASES: Readonly<Record<string, readonly string[]>> = {
  ree: ['rare earths', 'rare earth', 'rare earth elements'],
  aluminum: ['aluminum', 'aluminium'],
};
const MINERAL_STAGES: ReadonlyArray<[string, string]> = [['mine', 'mine output'], ['refinery', 'refinery output']];

function mineralUnit(unit: unknown): string {
  return clean(unit, 30) || 'units not given';
}

function producerRows(stage: Row): Row[] {
  return rows(stage.countries).sort((a, b) => (num(b.output) ?? -1) - (num(a.output) ?? -1));
}

function producerText(p: Row): string {
  const output = num(p.output);
  const share = num(p.share);
  const name = p.residual === true ? 'other countries together' : clean(p.country, 40) || countryName(p.iso2) || 'unnamed country';
  if (p.withheld === true || output === null) return `${name} (output withheld by the source)`;
  return `${name} ${int(output)}${share !== null ? ` (${share.toFixed(1)}%)` : ''}`;
}

export function buildMineralProduction(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !isRow(data.commodities)) return null;
  const all = Object.values(data.commodities).filter(isRow).filter((c) => isRow(c.stages));
  if (all.length === 0) return null;
  const label = (c: Row) => clean(c.label, 30) || clean(c.id, 30);
  const named = all.filter((c) => [normalizePhrase(label(c)), ...(MINERAL_PHRASES[clean(c.id, 30)] ?? [])].some((p) => p && input.question.includes(` ${p} `)));
  const codes = input.scope ? scopeCodes(input.scope) : null;
  const stagesOf = (c: Row) => MINERAL_STAGES.flatMap(([id, what]) => (isRow((c.stages as Row)[id]) ? [{ what, stage: (c.stages as Row)[id] as Row }] : []));

  const lines = [
    `Output of ${all.length} minerals by country for ${num(data.dataYear) ?? 'the latest year'}, from the US Geological Survey's Mineral Commodity Summaries with British Geological Survey figures where the USGS has none. Mine output and refinery output are separate stages. Most figures are estimates, and a share is of the world total the source gives. ${snapshotLine(input.fetchedAt)}`.trim(),
    `Minerals covered: ${all.map(label).join(', ')}.`,
  ];
  const detailLines: string[] = [];
  for (const c of named) {
    const stages = stagesOf(c);
    for (const [id, what] of MINERAL_STAGES) {
      if (!isRow((c.stages as Row)[id])) lines.push(`${label(c)}, ${what}: not in this dataset.`);
    }
    for (const { what, stage } of stages) {
      const producers = producerRows(stage);
      const total = num(stage.worldTotal);
      lines.push(`${label(c)}, ${what}, in ${mineralUnit(stage.unit ?? c.unit)}${total !== null ? `: world total ${int(total)}` : ''}. Its producers are listed below.`);
      const inScope = codes ? producers.filter((p) => codes.has(iso2(p.iso2))) : [];
      detailLines.push(...[...inScope, ...producers.filter((p) => !inScope.includes(p))].slice(0, named.length > 1 ? 5 : 9).map((p) => `- ${label(c)}, ${what}: ${producerText(p)}`));
      if (codes && inScope.length === 0) detailLines.push(`- ${label(c)}, ${what}: no row for ${scopeLabel(input.scope!)}`);
    }
  }
  if (named.length) return fitRows(lines, detailLines, 'producer rows').join('\n');

  if (codes) {
    const holdings = all.flatMap((c) => stagesOf(c).flatMap(({ what, stage }) => producerRows(stage)
      .filter((p) => codes.has(iso2(p.iso2)))
      .map((p) => ({ share: num(p.share) ?? -1, line: `- ${label(c)}, ${what}: ${producerText(p)} ${p.withheld === true ? '' : mineralUnit(stage.unit ?? c.unit)}`.trim() }))));
    if (holdings.length === 0) {
      lines.push(`No row names ${scopeLabel(input.scope!)} as a producer of any of them. The source lists the main producers of each mineral and groups the rest as other countries.`);
      return lines.join('\n');
    }
    lines.push(`Rows for ${scopeLabel(input.scope!)}, largest share first:`);
    return fitRows(lines, holdings.sort((a, b) => b.share - a.share).map((h) => h.line), 'rows', 12).join('\n');
  }
  lines.push('Largest producer of each:');
  return fitRows(lines, all.flatMap((c) => stagesOf(c).flatMap(({ what, stage }) => {
    const top = producerRows(stage).find((p) => p.residual !== true);
    return top ? [`- ${label(c)}, ${what}: ${producerText(top)} ${mineralUnit(stage.unit ?? c.unit)}`] : [];
  })), 'rows').join('\n');
}

// ── Gold ─────────────────────────────────────────────────────────────────────

function usd(n: number, digits = 2): string {
  return `$${n.toLocaleString('en-US', { minimumFractionDigits: digits, maximumFractionDigits: digits })}`;
}

function goldPriceLine(extended: unknown): string | null {
  const gold = isRow(extended) && isRow(extended.gold) ? extended.gold : null;
  const price = gold ? num(gold.price) : null;
  if (!gold || price === null) return null;
  const returns = isRow(gold.returns) ? gold.returns : {};
  const range = isRow(gold.range52w) ? gold.range52w : {};
  const moves = ([['w1', '1 week'], ['m1', '1 month'], ['ytd', 'year to date'], ['y1', '1 year']] as const)
    .flatMap(([key, what]) => (num(returns[key]) !== null ? [`${what} ${signed(num(returns[key])!)}%`] : []));
  const hi = num(range.hi);
  const lo = num(range.lo);
  return `Gold futures: ${usd(price)} a troy ounce${moves.length ? `. Change: ${moves.join(', ')}` : ''}`
    + `${hi !== null && lo !== null ? `. 52-week range ${usd(lo)} to ${usd(hi)}` : ''}.`;
}

function goldReserveLines(reserves: unknown): string[] {
  if (!isRow(reserves)) return [];
  const month = clean(reserves.asOfMonth, 7) || 'month not given';
  const holders = rows(reserves.topHolders);
  const mover = (m: Row) => `${clean(m.name, 30) || clean(m.iso3, 3)} ${signed(num(m.deltaTonnes12m) ?? 0)} t`;
  // The IMF series is in dollars for some months. The seeder then writes tonnes as 0 and leaves the buyer lists empty.
  if (reserves.valueIsOunces !== true) {
    const byShare = [...holders].filter((h) => num(h.pctOfReserves) !== null).sort((a, b) => num(b.pctOfReserves)! - num(a.pctOfReserves)!);
    return [
      `Central-bank gold, IMF reserve data for ${month}: this snapshot has only the share of each bank's total reserves held in gold. It has no tonnes held and no purchases or sales, so it does not show how much gold central banks are buying.`,
      ...(byShare.length ? [`Highest gold share of reserves among ${holders.length} large holders: ${byShare.slice(0, 8).map((h) => `${clean(h.name, 30)} ${num(h.pctOfReserves)!.toFixed(1)}%`).join(', ')}.`] : []),
    ];
  }
  const total = num(reserves.totalTonnes);
  const buyers = rows(reserves.topBuyers12m);
  const sellers = rows(reserves.topSellers12m);
  return [
    `Central-bank gold, IMF reserve data for ${month}${total !== null ? `: ${int(total)} tonnes held by the reporting banks` : ''}. Changes are over 12 months and cover only banks that report to the IMF.`,
    ...(buyers.length ? [`Largest buyers over 12 months: ${buyers.slice(0, 8).map(mover).join(', ')}.`] : ['No bank shows a 12-month purchase in this snapshot.']),
    ...(sellers.length ? [`Largest sellers over 12 months: ${sellers.slice(0, 5).map(mover).join(', ')}.`] : []),
    ...(holders.length ? [`Largest holders: ${holders.slice(0, 8).map((h) => `${clean(h.name, 30)} ${int(num(h.tonnes) ?? 0)} t`).join(', ')}.`] : []),
  ];
}

function goldEtfLine(etf: unknown): string | null {
  const tonnes = isRow(etf) ? num(etf.tonnes) : null;
  if (!isRow(etf) || tonnes === null) return null;
  const aum = num(etf.aumUsd);
  const moves = ([['changeW1Tonnes', '1 week'], ['changeM1Tonnes', '1 month'], ['changeY1Tonnes', '1 year']] as const)
    .flatMap(([key, what]) => (num(etf[key]) !== null ? [`${what} ${signed(num(etf[key])!, 2)} t`] : []));
  return `SPDR Gold Shares (GLD), the largest gold ETF, held ${tonnes.toLocaleString('en-US')} tonnes on ${clean(etf.asOfDate, 10) || 'date not given'}`
    + `${aum !== null ? ` (${usd(aum / 1e9, 1)} billion)` : ''}${moves.length ? `. Change in holdings: ${moves.join(', ')}` : ''}.`;
}

function goldPositioningLine(cot: unknown): string | null {
  const gold = isRow(cot) ? rows(cot.instruments).find((i) => clean(i.code, 4) === 'GC') : undefined;
  const funds = gold && isRow(gold.managedMoney) ? gold.managedMoney : null;
  if (!gold || !funds || num(funds.longPositions) === null || num(funds.shortPositions) === null) return null;
  const weekly = num(funds.wowNetDelta);
  const interest = num(gold.openInterest);
  const long = num(funds.longPositions)!;
  const short = num(funds.shortPositions)!;
  // The net is worked out here. Given only the two sides, the short side was reported as a net short.
  const net = long === short ? 'hold equal long and short positions' : `are net ${long > short ? 'long' : 'short'} by ${int(Math.abs(long - short))} contracts`;
  return `CFTC report of ${clean(gold.reportDate, 10) || 'date not given'} on COMEX gold futures: managed-money funds ${net} (${int(long)} long, ${int(short)} short)`
    + `${weekly !== null ? `, a net change of ${weekly > 0 ? '+' : ''}${int(weekly)} contracts on the week` : ''}${interest !== null ? `; open interest ${int(interest)} contracts` : ''}.`;
}

export function buildGoldMarket(extended: unknown, reserves: unknown, etf: unknown, cot: unknown, input: DatasetBuildInput): string | null {
  const lines = [goldPriceLine(extended), ...goldReserveLines(reserves), goldEtfLine(etf), goldPositioningLine(cot)].filter((line): line is string => line !== null);
  if (lines.length === 0) return null;
  return [`Gold: futures price, central-bank reserves, the largest gold fund's holdings and futures positioning. ${snapshotLine(input.fetchedAt)}`.trim(), ...lines].join('\n');
}

// ── Grocery prices ───────────────────────────────────────────────────────────

const CONSUMER_PRICE_MARKET = 'AE';

/** Months since year zero of a `YYYY-MM` label, so two labels can be told to be one month apart. */
function monthIndex(label: string): number {
  return Number(label.slice(0, 4)) * 12 + Number(label.slice(5, 7));
}

/** The FAO index is a world price of traded food commodities, not what shoppers pay in any country. */
function faoFoodPriceLines(fao: unknown): string[] {
  const points = isRow(fao) ? rows(fao.points).filter((p) => num(p.ffpi) !== null && /^\d{4}-\d{2}$/.test(clean(p.date, 7))) : [];
  const latest = points[points.length - 1];
  if (!latest) return [];
  const changes = ([['momPct', 'the month before'], ['yoyPct', 'a year earlier']] as const)
    .flatMap(([key, what]) => (isRow(fao) && num(fao[key]) !== null ? [`, ${signed(num(fao[key])!)}% on ${what}`] : []));
  // A group level with no change beside it was read as a fall: three of four answers said every group fell.
  const before = points[points.length - 2];
  const monthBefore = before && monthIndex(clean(before.date, 7)) === monthIndex(clean(latest.date, 7)) - 1 ? before : null;
  const groups = ([['cereals', 'cereals'], ['oils', 'vegetable oils'], ['meat', 'meat'], ['dairy', 'dairy'], ['sugar', 'sugar']] as const)
    .flatMap(([key, what]) => {
      const level = num(latest[key]);
      if (level === null) return [];
      const prior = monthBefore ? num(monthBefore[key]) : null;
      return [`${what} ${level.toFixed(1)}${prior !== null && prior > 0 ? ` (${signed(((level - prior) / prior) * 100)}%)` : ''}`];
    });
  const groupLabel = monthBefore ? 'By group, index level and its change on the month before' : 'By group, index level only, with no change given';
  return [
    `World food commodity prices, FAO Food Price Index for ${clean(latest.date, 7)}: ${num(latest.ffpi)!.toFixed(1)} (2014-2016 = 100)${changes.join('')}${groups.length ? `. ${groupLabel}: ${groups.join(', ')}` : ''}.`,
    'The FAO index tracks world export prices of food commodities. It is not the price shoppers pay in any one country.',
  ];
}

export function buildConsumerPrices(overview: unknown, movers: unknown, fao: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(overview) && !isRow(movers) && faoFoodPriceLines(fao).length === 0) return null;
  const market = countryName(CONSUMER_PRICE_MARKET);
  const elsewhere = input.scope && !scopeCodes(input.scope).has(CONSUMER_PRICE_MARKET) ? scopeLabel(input.scope) : '';
  const lines = [
    `World Monitor tracks shelf prices of groceries at online retailers in one country only: ${market}. It tracks no other country's shop prices. ${snapshotLine(input.fetchedAt)}`.trim(),
  ];
  if (elsewhere) lines.push(`There is no price data for ${elsewhere} in this dataset, so it cannot show whether prices there rose or fell. The ${market} figures below say nothing about ${elsewhere}.`);
  if (isRow(overview)) {
    const essentials = num(overview.essentialsIndex);
    const week = num(overview.wowPct);
    const month = num(overview.momPct);
    const coverage = num(overview.coveragePct);
    if (essentials !== null) {
      lines.push(`${market}, essentials basket index: ${essentials.toFixed(1)} (100 is the basket's cost when tracking began)`
        + `${week !== null ? `, ${signed(week)}% on the week` : ''}${month !== null ? `, ${signed(month)}% on the month` : ''}`
        + `${coverage !== null ? `. ${coverage.toFixed(0)}% of basket items had a current price` : ''}.`);
    }
    const categories = elsewhere ? [] : rows(overview.topCategories).filter((c) => num(c.currentIndex) !== null);
    if (categories.length) {
      lines.push('By category (index, change on the week, change on the month):');
      lines.push(...categories.slice(0, 8).map((c) => `- ${clean(c.name, 30) || 'Unnamed category'}: ${num(c.currentIndex)!.toFixed(1)}`
        + `${num(c.wowPct) !== null ? `, ${signed(num(c.wowPct)!)}%` : ''}${num(c.momPct) !== null ? `, ${signed(num(c.momPct)!)}%` : ''}`));
    }
  }
  if (isRow(movers) && !elsewhere) {
    const moverLine = (m: Row) => `${clean(m.title, 50) || 'Unnamed product'} ${signed(num(m.changePct) ?? 0)}% (now ${num(m.currentPrice) ?? 'price not given'} ${clean(m.currencyCode, 3)})`;
    const risers = rows(movers.risers);
    const fallers = rows(movers.fallers);
    if (risers.length) lines.push(`Largest single-product rises over 30 days: ${risers.slice(0, 3).map(moverLine).join('; ')}.`);
    if (fallers.length) lines.push(`Largest single-product falls over 30 days: ${fallers.slice(0, 3).map(moverLine).join('; ')}.`);
  }
  if (isRow(overview) || isRow(movers)) lines.push(`The ${market} figures are prices at a few retailers for a small basket, not an official inflation rate.`);
  lines.push(...faoFoodPriceLines(fao));
  return lines.join('\n');
}

// ── Tariff averages ──────────────────────────────────────────────────────────

const TARIFF_INDEX_KEY = 'trade:tariffs:v2:index';
const MAX_TARIFF_REPORTERS = 3;
const ISO2_TO_UN: ReadonlyMap<string, string> = new Map(Object.entries(UN_TO_ISO2 as Record<string, string>).map(([un, code]) => [code, un]));

const EU_TARIFF_CODE = '918';

interface TariffReporter {
  label: string;
  /** The codes its series may be stored under, the first that exists wins. */
  codes: string[];
  /** EU members the question named. They apply the EU's tariff and have no series of their own. */
  members: string[];
}

/**
 * The tariff series a question reads: the countries it names, or the United
 * States. The seed is keyed by the code WTO reports for each economy. For
 * India, Norway and Switzerland that has been the UN code and the UN Comtrade
 * one at different times, so both are tried (#12133).
 */
function tariffReporters(scope: GeoScope | null): TariffReporter[] {
  const named = scope?.countries.length ? scope.countries : [{ code: 'US', label: countryName('US') }];
  const reporters: TariffReporter[] = [];
  for (const { code, label } of named) {
    const un = ISO2_TO_UN.get(code);
    if (!un) continue;
    if (EU_MEMBER_REPORTERS.has(un)) {
      const eu = reporters.find((r) => r.codes[0] === EU_TARIFF_CODE);
      if (eu) eu.members.push(label);
      else reporters.push({ label: 'European Union', codes: [EU_TARIFF_CODE], members: [label] });
    } else {
      reporters.push({ label, codes: [un, ...(M49_TO_WTO_CODE[un] ? [M49_TO_WTO_CODE[un]!] : [])], members: [] });
    }
  }
  return reporters.slice(0, MAX_TARIFF_REPORTERS);
}

const tariffKey = (code: string) => `trade:tariffs:v2:${code}`;

export function buildTariffs(payloads: readonly unknown[], input: DatasetBuildInput): string | null {
  const [index, ...series] = payloads;
  const reporters = tariffReporters(input.scope);
  const covered = isRow(index) && Array.isArray(index.reporters) ? new Set(index.reporters.map(String)) : null;
  if (!covered && series.every((s) => !isRow(s))) return null;

  const lines = [
    `Average tariff each country applies to imports, by year: the WTO most-favoured-nation (MFN) simple average over all products${covered ? `, for ${covered.size} countries` : ''}. ${snapshotLine(input.fetchedAt)}`.trim(),
    'An MFN average is the standard rate a country applies to every WTO member alike. It is not a rate on one partner\'s goods. Extra duties aimed at one country, such as the US Section 301 and Section 232 duties on Chinese goods, are not in this dataset, and neither is any rate for one pair of countries.',
  ];
  for (const [i, reporter] of reporters.entries()) {
    const payload = series[i];
    const points = isRow(payload) ? rows(payload.datapoints).filter((p) => num(p.year) !== null && num(p.tariffRate) !== null).sort((a, b) => num(b.year)! - num(a.year)!) : [];
    if (points.length === 0) {
      lines.push(`- ${reporter.label}: ${covered && !reporter.codes.some((code) => covered.has(code)) ? 'not one of the countries this dataset covers' : 'its series did not load for this answer'}.`);
      continue;
    }
    // The WTO reports one tariff for the EU. Its members have no series, and a member read as "not covered" was answered as no data.
    if (reporter.members.length) lines.push(`- ${reporter.members.join(', ')}: ${reporter.members.length > 1 ? 'they are European Union members and apply' : 'it is a European Union member and applies'} the EU's common tariff, in the next row. No separate national rate exists.`);
    const at = (p: Row) => `${num(p.tariffRate)!.toFixed(1)}% in ${num(p.year)}`;
    const earlier = [points[1], points.find((p) => num(p.year)! <= num(points[0]!.year)! - 5), points[points.length - 1]]
      .filter((p, at_, list): p is Row => p !== undefined && list.indexOf(p) === at_ && p !== points[0]);
    lines.push(`- ${reporter.label}, MFN simple average on all imports: ${at(points[0]!)}${earlier.length ? ` (${earlier.map(at).join(', ')})` : ''}.`);
    const effective = isRow(payload) && isRow(payload.effectiveTariffRate) ? payload.effectiveTariffRate : null;
    if (effective && num(effective.tariffRate) !== null) {
      lines.push(`- ${reporter.label}, effective rate: ${num(effective.tariffRate)!.toFixed(2)}% for the period starting ${clean(effective.observationPeriod, 10) || 'date not given'}. This is customs duties collected divided by the value of goods imported, across every partner, from ${clean(effective.sourceName, 30) || 'FRED'}. It includes the extra duties the MFN average leaves out.`);
    }
  }
  if (reporters.length > 1) lines.push('Each row is what that country charges on its own imports from all partners. No row is the rate one of these countries charges the other.');
  return lines.join('\n');
}

// ── Oil supply and trade ─────────────────────────────────────────────────────

const OIL_TRADE_KEY = 'energy:oil-trade-series:v1';
const MAX_OIL_COUNTRIES = 2;

function oilCountries(scope: GeoScope | null): Array<{ code: string; label: string }> {
  return scope?.countries.slice(0, MAX_OIL_COUNTRIES) ?? [];
}

/** The newest reported value of a monthly series that ends in `to`, with its month. */
function latestMonthly(series: unknown, to: string): { value: number; month: string } | null {
  if (!Array.isArray(series) || !/^\d{4}-\d{2}$/.test(to)) return null;
  for (let i = series.length - 1; i >= 0; i -= 1) {
    const value = num(series[i]);
    if (value === null) continue;
    const end = new Date(Date.UTC(Number(to.slice(0, 4)), Number(to.slice(5)) - 1 - (series.length - 1 - i), 1));
    return { value, month: end.toISOString().slice(0, 7) };
  }
  return null;
}

function kbd(reading: { value: number; month: string } | null): string {
  return reading ? `${int(reading.value)} kb/d (${reading.month})` : 'not reported';
}

function jodiBalanceLines(label: string, jodi: Row): string[] {
  const crude = isRow(jodi.crude) ? jodi.crude : {};
  const month = clean(jodi.dataMonth, 7) || 'month not given';
  const figure = (v: unknown) => (num(v) !== null ? `${int(num(v)!)} kb/d` : 'not reported');
  const products = ['gasoline', 'diesel', 'jet', 'fuelOil', 'lpg', 'naphtha'].map((id) => (isRow(jodi[id]) ? jodi[id] as Row : {}));
  // A product JODI did not report is null, not zero: a sum over fewer than six says how many it covers.
  const sum = (field: string) => {
    const reported = products.flatMap((p) => (num(p[field]) !== null ? [num(p[field])!] : []));
    if (reported.length === 0) return 'not reported';
    const total = `${int(reported.reduce((a, b) => a + b, 0))} kb/d`;
    return reported.length === products.length ? total : `${total} from the ${reported.length} of ${products.length} products that reported it`;
  };
  const imports = num(crude.importsKbd);
  const exports = num(crude.exportsKbd);
  // With both sides reported the difference is stated: imports above exports were read as a net exporter.
  const net = imports !== null && exports !== null && imports !== exports
    ? ` (a net crude ${imports > exports ? 'importer' : 'exporter'} by ${int(Math.abs(imports - exports))} kb/d)`
    : '';
  return [
    `${label}, its own report to JODI for ${month}: crude oil imports ${figure(crude.importsKbd)}, crude exports ${figure(crude.exportsKbd)}${net}, crude production ${figure(crude.productionKbd)}, refinery intake ${figure(crude.refineryIntakeKbd)}.`,
    `${label}, six main refined products together for ${month}: demand ${sum('demandKbd')}, imports ${sum('importsKbd')}, exports ${sum('exportsKbd')}.`,
  ];
}

export function buildOilTrade(payloads: readonly unknown[], input: DatasetBuildInput): string | null {
  const [series, ...balances] = payloads;
  const named = oilCountries(input.scope);
  const exporters = isRow(series) && isRow(series.countries) ? Object.values(series.countries).filter(isRow) : [];
  if (exporters.length === 0 && balances.every((b) => !isRow(b))) return null;
  const through = isRow(series) ? clean(series.throughMonth, 7) : '';

  const lines = [
    `Oil supply and trade in thousand barrels a day (kb/d). Two sources: each country's own monthly report to the Joint Organisations Data Initiative (JODI), and a series for ${exporters.length || 24} exporting countries${through ? ` through ${through}` : ''}. Months differ by source and country, so each figure carries its month. ${snapshotLine(input.fetchedAt)}`.trim(),
  ];
  for (const [i, country] of named.entries()) {
    const jodi = balances[i];
    if (isRow(jodi)) lines.push(...jodiBalanceLines(country.label, jodi));
    // A missing key and a failed read both arrive as null, so the line claims neither.
    else lines.push(`${country.label}: no JODI oil report was read for this answer, so its own import, export and production figures are not here.`);
  }
  const exporterLine = (e: Row) => {
    const to = clean(e.to, 7);
    const jodi = isRow(e.jodi) ? e.jodi : {};
    const production = isRow(e.production) ? e.production : {};
    return `- ${clean(e.name, 30) || countryName(e.iso2)}: crude exports ${kbd(latestMonthly(jodi.crudeExportsKbd, to))} by its own JODI report; liquids production ${kbd(latestMonthly(production.kbd, to))}, an EIA estimate`;
  };
  const namedExporters = exporters.filter((e) => named.some((c) => c.code === iso2(e.iso2)));
  if (namedExporters.length) lines.push('From the exporter series:', ...namedExporters.map(exporterLine));

  // Each exporter's buyers are a sample of the countries that file imports with UN Comtrade.
  for (const country of named) {
    const iso3 = (ISO2_TO_ISO3 as Record<string, string>)[country.code];
    const suppliers = exporters.flatMap((e) => {
      const reporters = isRow(e.mirror) && isRow(e.mirror.reporters) ? e.mirror.reporters : {};
      const buyer = iso3 && isRow(reporters[iso3]) ? reporters[iso3] as Row : null;
      const reading = buyer ? latestMonthly(buyer.crudeKbd, clean(e.to, 7)) : null;
      return reading ? [{ name: clean(e.name, 30) || countryName(e.iso2), reading }] : [];
    }).sort((a, b) => b.reading.value - a.reading.value);
    if (suppliers.length === 0) {
      // Not every importer is in the series. Unsaid, the answer named suppliers from memory.
      // Said only when the series was read, and not of an exporter, whose own row answers for it.
      if (exporters.length > 0 && !namedExporters.some((e) => iso2(e.iso2) === country.code)) {
        lines.push(`${country.label}: no list of the countries that supply its crude is held here, so its suppliers cannot be named or ranked from these figures.`);
      }
      continue;
    }
    lines.push(`Crude that ${country.label} declared importing from the exporters in the series, by supplier, from UN Comtrade: ${suppliers.slice(0, 8).map((s) => `${s.name} ${kbd(s.reading)}`).join(', ')}.`
      + ` Do not add these into a total for ${country.label}: suppliers outside the series are missing and the months differ.`);
  }
  if (named.length === 0 && exporters.length) {
    const ranked = exporters
      .map((e) => ({ e, exports: latestMonthly(isRow(e.jodi) ? e.jodi.crudeExportsKbd : null, clean(e.to, 7)) }))
      .sort((a, b) => (b.exports?.value ?? -1) - (a.exports?.value ?? -1));
    return fitRows([...lines, 'Exporters in the series, largest reported crude exports first:'], ranked.map(({ e }) => exporterLine(e)), 'exporters', 10).join('\n');
  }
  return lines.join('\n');
}

// ── Chokepoint dependencies ──────────────────────────────────────────────────

/** Commodity words a question uses that the dataset's own names do not carry. */
const DEPENDENCY_COMMODITY_PHRASES: Readonly<Record<string, readonly string[]>> = {
  'crude oil': ['oil', 'crude'],
  'liquefied natural gas': ['lng', 'natural gas', 'gas'],
  'refined petroleum': ['fuel', 'petrol', 'gasoline', 'diesel', 'refined products'],
  'rare earths': ['rare earth'],
  aluminum: ['aluminium'],
  corn: ['maize'],
  soybeans: ['soy', 'soybean'],
};
const DEPENDENCY_ENERGY = ['crude oil', 'liquefied natural gas', 'refined petroleum'];

/** An alias two chokepoints share, such as "red sea" for Suez and Bab el-Mandeb, names neither of them. */
function isSharedAlias(alias: string): boolean {
  return CHOKEPOINTS.filter((c) => c.aliases.includes(alias)).length > 1;
}

/** The chokepoints a question names by their own name or an alias no other chokepoint has, in the table's order. */
function outrightChokepoints(question: string): ChokepointName[] {
  return CHOKEPOINTS.filter((c) => [normalizePhrase(c.name), ...c.aliases.filter((a) => !isSharedAlias(a))].some((p) => question.includes(` ${p} `)));
}

/** The chokepoints a question names outright, then those it reaches only through a shared alias. */
function questionChokepoints(question: string): ChokepointName[] {
  const outright = outrightChokepoints(question);
  const shared = CHOKEPOINTS.filter((c) => !outright.includes(c) && c.aliases.some((a) => isSharedAlias(a) && question.includes(` ${a} `)));
  return [...outright, ...shared];
}

function percent(share: number): string {
  return `${(share * 100).toFixed(share >= 0.1 ? 0 : 1)}%`;
}

export function buildChokepointDependencies(payloads: readonly unknown[], input: DatasetBuildInput): string | null {
  const [manifest, ...shards] = payloads;
  if (!isRow(manifest)) return null;
  const covered = Array.isArray(manifest.chokepointIds) ? manifest.chokepointIds.map(String) : [];
  const coveredNames = covered.map((id) => CHOKEPOINTS.find((c) => c.id === id)?.name ?? clean(id, 30)).join(', ');
  const named = questionChokepoints(input.question);
  const head = `How much of each country's imports of a commodity normally ships through a chokepoint, from World Monitor's supply-vulnerability model. ${snapshotLine(input.fetchedAt)}`.trim();
  if (named.length === 0) {
    return [head, `It covers ${covered.length} chokepoints: ${coveredNames}. The question names none of them, so no rows were read. Ask about one of them by name.`].join('\n');
  }
  const target = named.find((c) => covered.includes(c.id));
  if (!target) {
    return [head, `It has no rows for ${named.map((c) => c.name).join(' or ')}. It covers ${covered.length} chokepoints: ${coveredNames}.`].join('\n');
  }
  // Two slots hold the previous and the current run. The manifest names the one whose rows belong together.
  const shard = shards.find((s): s is Row => isRow(s) && isMatchingShard(manifest, s) && isRow(s.chokepoint) && s.chokepoint.id === target.id);
  if (!shard) return null;
  const all = rows((shard.chokepoint as Row).dependencies)
    // A row built from a provider whose licence bars republishing loses its score here, as it does on the public API.
    .map((raw) => mapChokepointDependency(enforceDependencyRedistributionPolicy(raw, true)));
  const scored = all.filter((d) => d.transitShare !== undefined && d.state !== 'insufficient_data');
  if (scored.length === 0) return null;
  const share = (d: ChokepointDependency) => d.transitShare ?? 0;
  const byShare = (list: readonly ChokepointDependency[]) => [...list].sort((a, b) => share(b) - share(a));
  const country = (d: ChokepointDependency) => clean(d.countryName, 40) || countryName(d.countryIso2);
  const commodity = (d: ChokepointDependency) => clean(d.commodity, 30);
  const pair = (d: ChokepointDependency) => `${percent(share(d))}${d.score !== undefined ? ` (score ${d.score.toFixed(0)}${d.band ? `, ${clean(d.band, 10)}` : ''})` : ''}`;
  const countries = new Set(scored.map((d) => d.countryIso2));
  const commodities = [...new Set(scored.map(commodity))];

  const lines = [
    head,
    `${target.name}: ${int(scored.length)} country-and-commodity rows, for ${countries.size} countries and ${commodities.length} commodities. The share is the part of that country's imports of that commodity routed through it. The score is a 0 to 100 supply-vulnerability score for the same row, which weighs more than the route. A row is one commodity: the dataset has no single figure for a country's whole trade.`,
  ];
  if (all.length > scored.length) lines.push(`${int(all.length - scored.length)} more rows have no figure to show.`);

  const codes = input.scope ? scopeCodes(input.scope) : null;
  const inScope = codes ? byShare(scored.filter((d) => codes.has(d.countryIso2))) : [];
  const asked = commodities.filter((name) => [normalizePhrase(name), ...(DEPENDENCY_COMMODITY_PHRASES[normalizePhrase(name)] ?? [])].some((p) => input.question.includes(` ${p} `)));
  if (codes) {
    if (inScope.length === 0) {
      // A row loses its figure when its inputs are missing or its provider bars republishing. That is not a share of zero.
      const hidden = all.filter((d) => codes.has(d.countryIso2)).length;
      lines.push(hidden > 0
        ? `${scopeLabel(input.scope!)}: ${int(hidden)} ${hidden === 1 ? 'row' : 'rows'} with no figure that can be shown, so how much of its imports goes through ${target.name} is not known here. That is not a share of zero.`
        : `No row for ${scopeLabel(input.scope!)}: the model routes none of its tracked imports through ${target.name}.`);
      return lines.join('\n');
    }
    const wanted = asked.length ? inScope.filter((d) => asked.includes(commodity(d))) : inScope;
    return fitRows([...lines, `Rows for ${scopeLabel(input.scope!)}, largest share first:`], (wanted.length ? wanted : inScope).map((d) => `- ${country(d)}, ${commodity(d)}: ${pair(d)}`), 'rows', 14).join('\n');
  }
  if (asked.length) {
    return fitRows([...lines, `${asked.join(', ')}, largest share first:`], byShare(scored.filter((d) => asked.includes(commodity(d)))).map((d) => `- ${commodity(d)}, ${country(d)}: ${pair(d)}`), 'rows', 14).join('\n');
  }
  const energy = DEPENDENCY_ENERGY.flatMap((id) => {
    const list = byShare(scored.filter((d) => normalizePhrase(commodity(d)) === id)).slice(0, 6);
    return list.length ? [`- ${commodity(list[0]!)}: ${list.map((d) => `${country(d)} ${percent(share(d))}`).join(', ')}`] : [];
  });
  if (energy.length) lines.push('Energy imports, largest shares:', ...energy);
  const perCountry = [...countries].map((code) => {
    const own = scored.filter((d) => d.countryIso2 === code);
    return { name: country(own[0]!), tracked: own.length, mostly: byShare(own.filter((d) => share(d) > 0.5)) };
  }).filter((c) => c.mostly.length > 0).sort((a, b) => b.mostly.length - a.mostly.length || b.tracked - a.tracked);
  return fitRows(
    [...lines, 'Countries with the most commodities that ship mostly (over half) through it:'],
    perCountry.map((c) => `- ${c.name}: ${c.mostly.length} of its ${c.tracked} tracked commodities (${c.mostly.slice(0, 4).map(commodity).join(', ')}${c.mostly.length > 4 ? ' and others' : ''})`),
    'countries',
    8,
  ).join('\n');
}

// ── Armed conflict events ────────────────────────────────────────────────────

const UCDP_VIOLENCE_PREFIX = 'UCDP_VIOLENCE_TYPE_';
const MONTH_NAMES = ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'];

/** `2026-10` as `October 2026`. */
function monthName(month: string): string {
  const name = MONTH_NAMES[Number(month.slice(5, 7)) - 1];
  return name ? `${name} ${month.slice(0, 4)}` : month;
}

function conflictEventLine(e: Row): string {
  const deaths = num(e.deathsBest);
  const low = num(e.deathsLow);
  const high = num(e.deathsHigh);
  const range = low !== null && high !== null && low !== high ? `, range ${int(low)} to ${int(high)}` : '';
  return `- ${utcDay(num(e.dateStart))}, ${clean(e.locationName, 50) || 'place not given'}, ${clean(e.country, 30)}: ${clean(e.sideA, 50) || 'unnamed party'} against ${clean(e.sideB, 50) || 'unnamed party'}`
    + `, ${enumWord(e.violenceType, UCDP_VIOLENCE_PREFIX) || 'type not given'}${deaths !== null ? `, ${plural(deaths, 'death')} (best estimate${range})` : ''}`;
}

export function buildConflictEvents(data: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(data) || !isRow(data.window)) return null;
  const months = isRow(data.window.months) ? Object.entries(data.window.months).flatMap(([month, count]) => (/^\d{4}-\d{2}$/.test(month) && num(count) !== null ? [[month, num(count)!] as const] : [])).sort((a, b) => a[0].localeCompare(b[0], 'en-US')) : [];
  const end = num(data.window.endMs);
  if (months.length === 0 || end === null) return null;
  const events = rows(data.events);
  const windowTotal = num(data.filteredCount) ?? months.reduce((sum, [, count]) => sum + count, 0);
  const thisMonth = new Date(input.nowMs).toISOString().slice(0, 7);
  const unpublished = Array.isArray(data.window.upstreamGapMonths) ? data.window.upstreamGapMonths.map(String).filter((m) => /^\d{4}-\d{2}$/.test(m)) : [];
  const latestMonth = months[months.length - 1]![0];

  const lines = [
    `Armed conflict events recorded by the Uppsala Conflict Data Program (UCDP). The newest event it has is dated ${utcDay(end)}. ${snapshotLine(input.fetchedAt)}`.trim(),
    latestMonth < thisMonth
      ? `It has nothing for ${monthName(thisMonth)}${unpublished.length > 1 ? `, and nothing for ${unpublished.filter((m) => m !== thisMonth).map(monthName).join(' or ')}` : ''}: UCDP has not published those months. No event count and no death count for ${monthName(thisMonth)} can be read from it, for any country.`
      : `Its newest month, ${monthName(latestMonth)}, is still being filled in.`,
    `Events worldwide by month: ${months.slice(-6).map(([month, count]) => `${month} ${int(count)}`).join(', ')}.`,
    'It gives no deaths per country or per month, and no events per country. A total for one country cannot be worked out from these figures, and a month with more events is not shown to be a deadlier month.',
  ];

  const scope = input.scope;
  if (!scope) return lines.join('\n');
  const local = events.filter((e) => textInScope(scope, clean(e.country, 40))).sort((a, b) => (num(b.dateStart) ?? 0) - (num(a.dateStart) ?? 0));
  if (local.length === 0) {
    lines.push(`None of the ${events.length} newest events held here is in ${scopeLabel(scope)}. They are a sample of ${int(windowTotal)} events, not a sign that nothing happened there.`);
    return lines.join('\n');
  }
  return fitRows(
    [...lines, `Newest events on record in ${scopeLabel(scope)}. They are a sample: ${events.length} of the ${int(windowTotal)} events are held here, the newest of each kind of violence. Do not add them up as a total for the country.`],
    local.map(conflictEventLine),
    'sampled events',
    6,
  ).join('\n');
}

// ── Good news ────────────────────────────────────────────────────────────────

const GOOD_NEWS_CATEGORY_LABELS: Readonly<Record<string, string>> = {
  positive: 'Good news',
  science: 'Science',
  nature: 'Nature',
  inspiring: 'Inspiring',
  community: 'Community',
};

export function buildGoodNews(source: unknown, geo: unknown, revoked: unknown, input: DatasetBuildInput): string | null {
  // A headline an operator took down must not come back through this section,
  // so without the takedown list no headline is shown at all.
  const takedowns = revoked instanceof Set ? revoked as ReadonlySet<string> : null;
  // The 15 minute digest cell, or the accepted snapshot that outlives it, which wraps the digest in `data`.
  const digest = isRow(source) && isRow(source.data) && isRow(source.data.categories) ? source.data : source;
  const collected = isRow(digest) && typeof digest.generatedAt === 'string' ? Date.parse(digest.generatedAt) : NaN;
  // The digest endpoint serves a snapshot for six hours and no longer. So does this section.
  const expired = Number.isFinite(collected) && input.nowMs - collected > LASTGOOD_MAX_AGE_MS;
  const categories = takedowns && !expired && isRow(digest) && isRow(digest.categories) ? digest.categories : null;
  const places = isRow(geo) ? rows(geo.events).filter((p) => num(p.count) !== null && clean(p.name, 40)) : [];
  if (!categories && places.length === 0) return null;

  const lines = [`Positive news World Monitor collects from good-news, science and nature publishers. Headlines are the publishers' own words.${categories && Number.isFinite(collected) ? ` Collected ${utcMinute(collected)}.` : ''}`];
  if (categories) {
    const perCategory = Object.entries(GOOD_NEWS_CATEGORY_LABELS).map(([id, label]) => {
      const bucket = isRow(categories[id]) ? rows((categories[id] as Row).items) : [];
      const kept = filterRevokedUrls(bucket, takedowns!).kept
        .filter((item) => clean(item.title, 140))
        .sort((a, b) => (num(b.publishedAt) ?? 0) - (num(a.publishedAt) ?? 0));
      return { label, kept };
    });
    const total = perCategory.reduce((sum, c) => sum + c.kept.length, 0);
    if (total > 0) {
      // One headline from each category in turn, so a busy category does not fill the list.
      const headlines: string[] = [];
      for (let round = 0; headlines.length < total; round += 1) {
        for (const c of perCategory) {
          const item = c.kept[round];
          if (item) headlines.push(`- ${c.label}: ${clean(item.title, 140)} (${clean(item.source, 30) || 'source not given'}, ${utcDay(num(item.publishedAt))})`);
        }
      }
      const { ordered } = namedFirst(headlines, input.question, (line) => line, ['good', 'news', 'positive', 'happy', 'stories', 'story']);
      const placeLine = places.length
        ? [`Places with the most positive stories on the map: ${[...places].sort((a, b) => num(b.count)! - num(a.count)!).slice(0, 5).map((p) => `${clean(p.name, 60)} ${int(num(p.count)!)}`).join(', ')}.`]
        : [];
      return fitRows([...lines, ...placeLine, `Newest headlines (${perCategory.filter((c) => c.kept.length).map((c) => `${c.label} ${c.kept.length}`).join(', ')}):`], ordered, 'headlines', 9).join('\n');
    }
  }
  if (places.length === 0) return null;
  lines.push(`Places with the most positive stories on the map: ${[...places].sort((a, b) => num(b.count)! - num(a.count)!).slice(0, 8).map((p) => `${clean(p.name, 60)} ${int(num(p.count)!)} (${clean(p.category, 30).replace(/-/g, ' ') || 'uncategorised'})`).join(', ')}.`);
  lines.push(expired
    ? 'Only story counts by place are here. The newest headline collection is more than six hours old, so no headline is shown and what the stories say cannot be read from this.'
    : 'Only story counts by place are here. There are no headlines, so what the stories say cannot be read from this.');
  return lines.join('\n');
}

// ── Hotspot escalation ───────────────────────────────────────────────────────

const HOTSPOT_BY_ID = new Map(INTEL_HOTSPOTS.map((h) => [h.id, h]));

export function buildHotspotEscalation(payloads: readonly unknown[], input: DatasetBuildInput): string | null {
  const [insights, riskScores, militaryFlights, unrest, earthquakes] = payloads.map((p) => (isRow(p) ? p : null));
  if (!insights && !riskScores && !militaryFlights && !unrest && !earthquakes) return null;
  const readings = scoreHotspotEscalation({ insights, riskScores, militaryFlights, unrest, earthquakes }, input.nowMs);
  if (readings.length === 0) return null;
  const line = (r: HotspotEscalationReading) => `- ${clean(r.name, 40)}: ${r.combinedScore.toFixed(1)} (news ${int(r.components.newsActivity)}, instability ${int(r.components.ciiContribution)}, nearby events ${int(r.components.geoConvergence)}, military flights ${int(r.components.militaryActivity)}; fixed baseline ${r.staticBaseline})`;
  const { ordered, named } = namedFirst(readings, input.question, (r) => `${r.name} ${HOTSPOT_BY_ID.get(r.hotspotId)?.location ?? ''}`, ['hotspot', 'hotspots']);
  const lines = [
    `Escalation level of ${readings.length} hotspots World Monitor watches, from 1 (calm) to 5 (most escalated), worked out for this answer. Each level is 70% four readings scored 0 to 100 (news matching the hotspot; the instability score of its countries; nearby events, which are protests, military flights and earthquakes within 300 km; and military flights near it) and 30% a fixed baseline for the hotspot on the same 1 to 5 scale. ${snapshotLine(input.fetchedAt)}`.trim(),
    'These are levels at this moment. No earlier levels are kept, so they cannot show which hotspot is rising or falling, or which is escalating fastest. Say so, then give the highest levels.',
    'Not counted in these levels: breaking-news flags, how fast news is arriving, and naval vessels.',
    named ? 'Hotspots the question names first, then the highest levels:' : 'Highest levels now:',
  ];
  return fitRows(lines, ordered.map(line), 'hotspots', 10).join('\n');
}

// ── Energy shock scenario ────────────────────────────────────────────────────

/** The chokepoints the scenario model covers. */
const SHOCK_CHOKEPOINT_IDS = new Set(['hormuz_strait', 'malacca_strait', 'suez', 'bab_el_mandeb']);
const MAX_SHOCK_COUNTRIES = 2;

interface ShockScenario {
  country: string;
  response: ComputeEnergyShockScenarioResponse;
}

/** What `computeEnergyShock` hands the builder: the scenarios it ran, or what the question left out. */
interface ShockResult {
  chokepoint: string | null;
  disruptionPct: number;
  scenarios: ShockScenario[];
}

function shockDisruptionPct(question: string): number {
  const stated = / (\d{1,3}) (?:percent|pct) /.exec(question);
  const pct = stated ? Number(stated[1]) : 100;
  return Math.min(100, Math.max(10, pct));
}

/**
 * Runs the scenario the public RPC runs, in process. It needs a country and
 * one of four chokepoints, and neither is guessed: a default would answer a
 * question the user did not ask.
 */
export async function computeEnergyShock(input: DatasetSourceInput): Promise<ShockResult> {
  // "The Red Sea" covers Suez and Bab el-Mandeb, so it alone runs neither: a scenario for the wrong route reads as an answer.
  const chokepoint = outrightChokepoints(input.question).find((c) => SHOCK_CHOKEPOINT_IDS.has(c.id)) ?? null;
  const countries = input.scope?.countries.slice(0, MAX_SHOCK_COUNTRIES) ?? [];
  const disruptionPct = shockDisruptionPct(input.question);
  if (!chokepoint || countries.length === 0) return { chokepoint: chokepoint?.name ?? null, disruptionPct, scenarios: [] };
  // The handler reads its request only through `req`.
  const ctx = { request: new Request('https://www.worldmonitor.app/api/chat-analyst'), pathParams: {}, headers: {} };
  const scenarios = await Promise.all(countries.map(async (country) => ({
    country: country.label,
    response: await computeEnergyShockScenario(ctx, { countryCode: country.code, chokepointId: chokepoint.id, disruptionPct, fuelMode: 'both' }),
  })));
  return { chokepoint: chokepoint.name, disruptionPct, scenarios };
}

function shockScenarioLines(chokepoint: string, { country, response: r }: ShockScenario): string[] {
  // The handler reads a missing input and an input that failed to read the same way, so the line claims neither.
  if (!r.dataAvailable) return [`${country}: no scenario could be run. The model did not get the oil import and demand figures it needs for this country. ${clean(r.assessment, 300)}`.trim()];
  const lines: string[] = [];
  const before = r.preCrisisBaseline;
  if (before && before.gulfCrudeShare > 0) {
    const rerouted = before.crudeLossAfterBypassKbd;
    lines.push(`${country}, crude oil: the model counts ${percent(before.gulfCrudeShare)} of its crude imports as exposed (the Gulf suppliers' share in ${clean(before.fromMonth, 7)} to ${clean(before.toMonth, 7)}, scaled for this route). Loss ${int(before.crudeLossKbd)} kb/d`
      + `${rerouted !== undefined && rerouted !== before.crudeLossKbd ? ` at first, ${int(rerouted)} kb/d once exporters reroute through pipelines that bypass ${chokepoint}` : ''}.`);
  }
  const now = r.currentFlows;
  if (now && now.gulfCrudeShare > 0) lines.push(`${country}, on its latest filings (${clean(now.fromMonth, 7)} to ${clean(now.toMonth, 7)}): ${percent(now.gulfCrudeShare)} of crude imports exposed, loss ${int(now.crudeLossKbd)} kb/d before any rerouting.`);
  const products = r.products.filter((p) => Number.isFinite(p.deficitPct));
  // The model works fuel shortfalls out at the loss after rerouting. Unlabelled, four of four answers gave them as the first month's.
  const afterRerouting = before?.crudeLossAfterBypassKbd !== undefined && before.crudeLossAfterBypassKbd !== before.crudeLossKbd;
  if (products.length) lines.push(`${country}, fuel shortfall as a share of demand${afterRerouting ? ', once exporters have rerouted' : ''}: ${products.map((p) => `${/^[A-Z]+$/.test(clean(p.product, 20)) ? clean(p.product, 20) : clean(p.product, 20).toLowerCase()} ${p.deficitPct.toFixed(0)}%`).join(', ')}.`);
  if (r.effectiveCoverDays === -1) lines.push(`${country} is a net oil exporter, so no days of import cover apply.`);
  if (clean(r.assessment, 300)) lines.push(`${country}, the model's summary: ${clean(r.assessment, 300)}`);
  // Under 90 days the summary names the worst fuel and the cover in one sentence, and the cover was read as that fuel's alone.
  if (r.effectiveCoverDays > 0 && r.effectiveCoverDays <= 90) {
    lines.push(`${country}, how long its oil stocks last: about ${int(r.effectiveCoverDays)} days against the crude it would lose. That counts all its oil stocks, not the stocks of one fuel.`);
  }
  const firstMonth = r.limitations.flatMap((note) => note.split(/(?<=\.)\s+/)).find((sentence) => /first month/i.test(sentence));
  if (firstMonth) lines.push(`${country}, first month: ${clean(firstMonth, 260)}`);
  if (r.gasSensitivity?.dataAvailable && clean(r.gasSensitivity.assessment, 420)) lines.push(`Gas: ${clean(r.gasSensitivity.assessment, 420)}`);
  return lines;
}

export function buildEnergyShock(result: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(result) || !Array.isArray(result.scenarios)) return null;
  const { chokepoint, disruptionPct, scenarios } = result as unknown as ShockResult;
  if (scenarios.length === 0) {
    const missing = [input.scope?.countries.length ? '' : 'a single country', chokepoint ? '' : 'one of those chokepoints'].filter(Boolean).join(' or ');
    return `World Monitor can model what a closed chokepoint does to one country's oil and gas supply. It needs a country and one of four chokepoints: Strait of Hormuz, Strait of Malacca, Suez Canal, Bab el-Mandeb. The question does not name ${missing || 'a single country'}, so no scenario was run. Say that, and ask which ${[input.scope?.countries.length ? '' : 'country', chokepoint ? '' : 'chokepoint'].filter(Boolean).join(' and ') || 'country'} to model. Do not estimate the impact from other data.`;
  }
  const lines = [
    `Scenario run for this question by World Monitor's energy shock model: ${chokepoint} ${disruptionPct}% closed. It is a model estimate from customs, JODI and IEA statistics, not a forecast, and it sets no length for the closure. kb/d is thousand barrels a day.`,
    ...scenarios.flatMap((s) => shockScenarioLines(chokepoint!, s)),
  ];
  return capLines(lines.join('\n'), MAX_DATASET_BLOCK_CHARS);
}

// ── Keyword spikes ───────────────────────────────────────────────────────────

const KEYWORD_SPIKE_WINDOW_HOURS = 2;
const KEYWORD_SPIKE_ROWS = 10;

/**
 * The spikes the MCP tool `get_keyword_spikes` returns for its default
 * arguments, so both share its 10-minute cache row, with the takedown list
 * every reader of news headlines applies (#7084).
 */
export async function computeKeywordSpikes(): Promise<{ result: KeywordSpikesResult; takedowns: ReadonlySet<string> | null } | null> {
  const [result, revoked] = await Promise.all([
    loadKeywordSpikes({ windowHours: KEYWORD_SPIKE_WINDOW_HOURS, minCount: DEFAULT_MIN_SPIKE_COUNT, limit: KEYWORD_SPIKE_ROWS }),
    readRevokedUrlSet(),
  ]);
  // No baseline or no stories at all is a feed that could not be read, not a quiet news day.
  if (result.spikes.length === 0 && result.note && result.baseline_hours === 0) return null;
  return { result, takedowns: revoked.readable ? revoked.urls : null };
}

export function buildKeywordSpikes(payload: unknown, input: DatasetBuildInput): string | null {
  if (!isRow(payload) || !isRow(payload.result)) return null;
  const result = payload.result;
  const takedowns = payload.takedowns instanceof Set ? payload.takedowns as ReadonlySet<string> : null;
  const spikes = rows(result.spikes).filter((s) => clean(s.term, 40) && num(s.count) !== null);
  const made = typeof result.generatedAt === 'string' ? Date.parse(result.generatedAt) : NaN;
  const baseline = num(result.baseline_hours);
  const lines = [
    `Words and names in far more news headlines than usual: stories of the last ${num(result.window_hours) ?? KEYWORD_SPIKE_WINDOW_HOURS} hours against${baseline !== null && baseline > 0 ? ` the ${baseline.toFixed(0)} hours before` : ' the hours before'}, over ${int(num(result.story_count) ?? 0)} stories from World Monitor's English-language news feeds.${Number.isFinite(made) ? ` Worked out ${utcMinute(made)}.` : ''}`,
    `A term is listed when at least ${DEFAULT_MIN_SPIKE_COUNT} stories carry it and that is well above its usual rate, or it was in no story of the hours before. These count news stories, not searches or social posts, and a term rising is not a judgement that the story matters.`,
  ];
  if (clean(result.note, 80)) lines.push('Some stories could not be read, so terms may be missing from this list.');
  if (spikes.length === 0) {
    lines.push('No term passes that test right now.');
    return lines.join('\n');
  }
  const { ordered } = namedFirst(spikes, input.question, (s) => clean(s.term, 40), ['keywords', 'keyword', 'spiking', 'spike', 'spikes', 'news', 'terms', 'trending']);
  // Every term the reader returned is listed. Rows cut at the size cap were read as the whole list:
  // with "Shows 7 of 10", and then with the count stated first, four of four answers said seven terms were spiking.
  // A full list is the reader's limit, not a count of every term that passes.
  lines.push(spikes.length >= KEYWORD_SPIKE_ROWS
    ? `At least ${spikes.length} terms pass that test right now. No more than ${KEYWORD_SPIKE_ROWS} are read, so more may pass:`
    : `${plural(spikes.length, 'term')} ${spikes.length === 1 ? 'passes' : 'pass'} that test right now:`);
  const figures = (s: Row) => {
    const rate = num(s.multiplier);
    const publishers = num(s.uniqueSources);
    // The reader gives a rate of 0 for a term that no earlier story carried. "0.0 times its usual rate" was read as a term that is not up.
    const against = rate === null ? '' : rate > 0 ? `, ${rate.toFixed(1)} times its usual rate` : `, none in the ${baseline !== null && baseline > 0 ? `${baseline.toFixed(0)} ` : ''}hours before`;
    return `${plural(num(s.count)!, 'story', 'stories')}${against}${publishers !== null ? `, ${plural(publishers, 'publisher')}` : ''}`;
  };
  const withHeadline = (s: Row) => {
    // Without the takedown list no headline is shown: one an operator removed must not come back here.
    const sample = takedowns ? filterRevokedUrls(rows(s.sampleHeadlines), takedowns).kept.find((h) => clean(h.title, 110)) : undefined;
    return `- ${clean(s.term, 40)}: ${figures(s)}${sample ? `. One headline: "${clean(sample.title, 110)}" (${clean(String(sample.source ?? '').split(',')[0], 40) || 'source not given'})` : ''}`;
  };
  // As many terms as fit carry a headline. The rest keep their figures, so no term is left out.
  for (let headlined = ordered.length; headlined >= 0; headlined -= 1) {
    const body = [...lines, ...ordered.slice(0, headlined).map(withHeadline), ...ordered.slice(headlined).map((s) => `- ${clean(s.term, 40)}: ${figures(s)}`)].join('\n');
    if (body.length <= MAX_DATASET_BLOCK_CHARS || headlined === 0) return body;
  }
  return lines.join('\n');
}

// ── Blocks for the tools the router could not reach before #12114 ────────────

const FOOD_STOCKS: DatasetBlockDefinition = {
  id: 'foodStocks',
  label: 'GrainStocks',
  title: 'World Grain Stocks',
  panels: [],
  layers: [],
  keys: () => ['resilience:food-stocks:v1'],
  build: ([data], input) => buildFoodStocks(data, input),
};

const MINERAL_PRODUCTION: DatasetBlockDefinition = {
  id: 'mineralProduction',
  label: 'MineralProduction',
  title: 'Mineral Production',
  panels: ['critical-minerals'],
  layers: ['minerals'],
  keys: () => ['supply-chain:mineral-production:v1'],
  build: ([data], input) => buildMineralProduction(data, input),
};

const GOLD_MARKET: DatasetBlockDefinition = {
  id: 'goldMarket',
  label: 'Gold',
  title: 'Gold',
  panels: ['gold-intelligence'],
  layers: [],
  keys: () => ['market:gold-extended:v1', 'market:gold-cb-reserves:v1', 'market:gold-etf-flows:v1', 'market:cot:v1'],
  parts: ['the gold price', 'central-bank gold reserves', 'gold fund holdings', 'futures positioning'],
  build: ([extended, reserves, etf, cot], input) => buildGoldMarket(extended, reserves, etf, cot, input),
};

const CONSUMER_PRICES: DatasetBlockDefinition = {
  id: 'consumerPrices',
  label: 'FoodPrices',
  title: 'Food Prices',
  panels: ['consumer-prices', 'fao-food-price-index'],
  layers: [],
  keys: () => [`consumer-prices:overview:${CONSUMER_PRICE_MARKET.toLowerCase()}`, `consumer-prices:movers:${CONSUMER_PRICE_MARKET.toLowerCase()}:30d`, 'economic:fao-ffpi:v1'],
  parts: ['the United Arab Emirates basket index', 'United Arab Emirates product price moves', 'the FAO world food price index'],
  build: ([overview, movers, fao], input) => buildConsumerPrices(overview, movers, fao, input),
};

const TARIFFS: DatasetBlockDefinition = {
  id: 'tariffs',
  label: 'Tariffs',
  title: 'Tariff Averages',
  panels: ['trade-policy'],
  layers: [],
  keys: (_nowMs, input) => [TARIFF_INDEX_KEY, ...tariffReporters(input.scope).map((r) => (r.codes.length > 1 ? r.codes.map(tariffKey) : tariffKey(r.codes[0]!)))],
  parts: ['the list of countries covered'],
  build: (payloads, input) => buildTariffs(payloads, input),
};

const OIL_TRADE: DatasetBlockDefinition = {
  id: 'oilTrade',
  label: 'OilTrade',
  title: 'Oil Supply and Trade',
  panels: [],
  layers: [],
  keys: (_nowMs, input) => [OIL_TRADE_KEY, ...oilCountries(input.scope).map((c) => `energy:jodi-oil:v1:${c.code}`)],
  parts: ['the series for the exporting countries'],
  build: (payloads, input) => buildOilTrade(payloads, input),
};

const CHOKEPOINT_DEPENDENCIES: DatasetBlockDefinition = {
  id: 'chokepointDependencies',
  label: 'ChokepointDependencies',
  title: 'Chokepoint Import Dependence',
  panels: ['supply-chain'],
  layers: [],
  keys: (_nowMs, input) => {
    const target = questionChokepoints(input.question)[0];
    return [CHOKEPOINT_DEPENDENCIES_KEY, ...(target ? [0, 1].map((slot) => chokepointDependencyShardKey(slot, target.id)) : [])];
  },
  build: (payloads, input) => buildChokepointDependencies(payloads, input),
};

const CONFLICT_EVENTS: DatasetBlockDefinition = {
  id: 'conflictEvents',
  label: 'ConflictEvents',
  title: 'Armed Conflict Events',
  panels: ['ucdp-events'],
  layers: ['ucdpEvents'],
  keys: () => ['conflict:ucdp-events-bootstrap:v1'],
  build: ([data], input) => buildConflictEvents(data, input),
};

const GOOD_NEWS: DatasetBlockDefinition = {
  id: 'goodNews',
  label: 'GoodNews',
  title: 'Good News',
  panels: ['positive-feed'],
  layers: ['positiveEvents'],
  // The digest cell lives 15 minutes and is rebuilt on request. The accepted snapshot behind it lives six hours.
  keys: () => [['news:digest:v1:happy:en', lastGoodKey('happy', 'en')], 'positive_events:geo-bootstrap:v1'],
  // The takedown list every reader of a news digest must apply (#7084).
  compute: async () => {
    const revoked = await readRevokedUrlSet();
    return revoked.readable ? revoked.urls : null;
  },
  parts: ['good-news headlines', 'story counts by place', 'good-news headlines'],
  build: ([digest, geo, revoked], input) => buildGoodNews(digest, geo, revoked, input),
};

const HOTSPOT_ESCALATION: DatasetBlockDefinition = {
  id: 'hotspotEscalation',
  label: 'HotspotEscalation',
  title: 'Hotspot Escalation Levels',
  panels: ['escalation-correlation'],
  layers: ['hotspots'],
  // The live score row lives ten minutes. The stale row behind it is what the rest of the analyst context reads.
  keys: () => ['news:insights:v1', [CII_RISK_SCORE_CACHE_KEYS.live, CII_RISK_SCORE_CACHE_KEYS.stale], 'military:flights:v1', 'unrest:events:v1', 'seismology:earthquakes:v1'],
  parts: ['news matches', 'country instability scores', 'military flights', 'protests', 'earthquakes'],
  build: (payloads, input) => buildHotspotEscalation(payloads, input),
};

const ENERGY_SHOCK: DatasetBlockDefinition = {
  id: 'energyShock',
  label: 'EnergyShock',
  title: 'Energy Shock Scenario',
  panels: [],
  layers: [],
  keys: () => [],
  compute: computeEnergyShock,
  build: ([result], input) => buildEnergyShock(result, input),
};

const KEYWORD_SPIKES: DatasetBlockDefinition = {
  id: 'keywordSpikes',
  label: 'KeywordSpikes',
  title: 'Keyword Spikes',
  panels: [],
  layers: [],
  keys: () => [],
  compute: computeKeywordSpikes,
  build: ([payload], input) => buildKeywordSpikes(payload, input),
};

// ── The tool table ───────────────────────────────────────────────────────────

export interface AnalystDataTool {
  /** The MCP tool that serves this data: the name the router, the battery and the registry share. */
  tool: string;
  /** One line written for the router. The MCP description is written for a different reader. */
  catalog: string;
  /**
   * The blocks a pick can load, by the dataset name the router passes. A tool
   * with one entry has no choice to make; a pick that names none loads them all.
   */
  datasets: Readonly<Record<string, DatasetBlockDefinition>>;
}

/** A hand-built builder from chat-analyst-datasets.ts: the router reuses it as it is. */
function existing(id: AnalystDatasetId): DatasetBlockDefinition {
  return DATASET_BY_ID.get(id)!;
}

export const ANALYST_DATA_TOOLS: readonly AnalystDataTool[] = [
  {
    tool: 'get_natural_disasters',
    catalog: 'Earthquakes of magnitude 4.5+ in the past week, satellite fire detections and wildfires, and open natural events: tropical storms, cyclones, typhoons, volcanoes, floods, droughts',
    datasets: { earthquakes: existing('earthquakes'), wildfires: existing('wildfires'), events: existing('naturalEvents') },
  },
  {
    tool: 'get_climate_data',
    catalog: 'Weather alerts in force (US National Weather Service, Canada, other national services: storm, flood, wind, heat, snow warnings) and weekly temperature and rainfall anomalies by region',
    datasets: { weather_alerts: WEATHER_ALERTS, temperature_anomalies: CLIMATE_ANOMALIES },
  },
  {
    tool: 'get_imd_cyclone_marine',
    catalog: 'India Meteorological Department sea and coastal bulletins: depression and cyclone warnings, wind, sea state and port signals for the Bay of Bengal, the Arabian Sea and India\'s coasts',
    datasets: { bulletins: CYCLONE_BULLETINS },
  },
  {
    tool: 'get_reservoir_levels',
    catalog: 'Water levels of about 50 strategic reservoirs and dams (Nile, Tigris-Euphrates, Mekong, Colorado and others) from satellite altimetry: low, falling or record levels',
    datasets: { levels: RESERVOIR_LEVELS },
  },
  {
    tool: 'get_health_signals',
    catalog: 'Disease outbreak reports (cholera, Ebola, mpox, measles and others) and air quality: PM2.5 and AQI readings by monitoring station and country',
    datasets: { outbreaks: existing('diseaseOutbreaks'), air_quality: AIR_QUALITY },
  },
  {
    tool: 'get_military_posture',
    catalog: 'Military aircraft and naval vessels seen per watched theater (Iran, Taiwan Strait, Baltic, Black Sea, Korea, South China Sea, Eastern Mediterranean, Israel/Gaza, Red Sea), posture level, surges, and aircraft types such as tankers and AWACS',
    datasets: { posture: existing('militaryPosture') },
  },
  {
    tool: 'get_chokepoint_status',
    catalog: 'Daily vessel transit counts against baseline, oil flow and disruption status for shipping chokepoints: Suez, Red Sea/Bab el-Mandeb, Hormuz, Panama, Malacca, Bosphorus and others',
    datasets: { transits: existing('chokepoints') },
  },
  {
    tool: 'get_supply_chain_data',
    catalog: 'Shipping freight rates: Baltic Dry Index (BDI) and its ship-size indices, Shanghai container freight indices (SCFI, CCFI), US freight indices, and listed shipping equities',
    datasets: { freight_rates: FREIGHT_RATES },
  },
  {
    tool: 'get_cyber_threats',
    catalog: 'Cyber threat indicators: malware families, command-and-control servers, phishing and malicious hosts, by severity, type and hosting country',
    datasets: { threats: existing('cyberThreats') },
  },
  {
    tool: 'get_infrastructure_status',
    catalog: 'Internet outages and shutdowns by country, traffic anomalies, and DDoS attack activity',
    datasets: { outages: existing('internetOutages') },
  },
  {
    tool: 'get_sanctions_data',
    catalog: 'Sanctions: countries under the most designations, and new OFAC and other list additions and removals',
    datasets: { sanctions: existing('sanctions') },
  },
  {
    tool: 'get_displacement_data',
    catalog: 'Refugees, asylum seekers and internally displaced people by country of origin and host country',
    datasets: { displacement: existing('displacement') },
  },
  {
    tool: 'get_aviation_status',
    catalog: 'Airport delays, ground stops and closures at about 85 major airports worldwide, by airport code and severity',
    datasets: { delays: existing('aviationDelays') },
  },
  {
    tool: 'get_focal_points',
    catalog: 'Focal points and hotspots to watch: places where news, military, protest and other signals converge right now',
    datasets: { focal_points: existing('focalPoints') },
  },
  {
    tool: 'get_fred_series',
    catalog: 'United States macro series only: CPI inflation, unemployment rate, Fed funds rate, 10-year Treasury yield, yield curve, GDP',
    datasets: { us_macro: existing('macroSeries') },
  },
  {
    tool: 'get_economic_data',
    catalog: 'Central-bank policy interest rates and whether a bank changed its rate: Federal Reserve, ECB, Bank of England, Bank of Japan, People\'s Bank of China, Reserve Bank of India, Bank of Korea, Bank of Canada, Swiss National Bank, Australia, Singapore, Brazil',
    datasets: { policy_rates: POLICY_RATES },
  },
  {
    tool: 'get_capital_flows',
    catalog: 'Cross-border capital flows by country: foreign inflows, residents\' outflows, capital flight, sudden stops and surges, foreign holdings of a country\'s securities',
    datasets: { flows: CAPITAL_FLOWS },
  },
  {
    tool: 'get_market_data',
    catalog: 'The Fear & Greed index and the market sentiment readings behind it: VIX, market breadth, credit spreads, the AAII investor survey. No stock, index, commodity, currency or crypto prices',
    datasets: { fear_greed: FEAR_GREED },
  },
  {
    tool: 'get_price_and_debt_indicators',
    catalog: 'Government debt by country: debt as a share of GDP, the debt total, and which countries are most indebted',
    datasets: { government_debt: GOVERNMENT_DEBT },
  },
  {
    tool: 'get_country_macro',
    catalog: 'Annual macro indicators for any country from the IMF: inflation, real GDP growth, unemployment, current account, GDP per person. Use it for every country except United States monthly series',
    datasets: { indicators: COUNTRY_MACRO },
  },
  {
    tool: 'get_cross_border_arrivals',
    catalog: 'People crossing borders in refugee situations (Sudan, South Sudan, DR Congo, Myanmar, Syria, Afghanistan, Sahel, Mediterranean routes): how many have arrived in each host country and recent changes',
    datasets: { situations: CROSS_BORDER_ARRIVALS },
  },
  {
    tool: 'get_social_velocity',
    catalog: 'What is trending on Reddit: the top rising posts on r/worldnews and r/geopolitics',
    datasets: { reddit: REDDIT_POSTS },
  },
  {
    tool: 'get_research_signals',
    catalog: 'Upcoming technology conferences and company earnings dates',
    datasets: { tech_events: TECH_EVENTS },
  },
  {
    tool: 'get_radiation_data',
    catalog: 'Radiation dose-rate readings at monitoring sites, against each site\'s baseline',
    datasets: { readings: RADIATION },
  },
  {
    tool: 'get_food_stocks',
    catalog: 'World grain and oilseed stocks from USDA estimates: ending stocks, stocks-to-use, production and consumption of wheat, corn, rice, soybeans, barley and palm oil. World totals only',
    datasets: { world_balance: FOOD_STOCKS },
  },
  {
    tool: 'get_mineral_production',
    catalog: 'Which countries mine and refine critical minerals, with output and world share: cobalt, lithium, nickel, copper, rare earths, graphite, tungsten, gallium, helium, aluminum, bauxite, alumina',
    datasets: { producers: MINERAL_PRODUCTION },
  },
  {
    tool: 'get_gold_intelligence',
    catalog: 'Gold only: the gold price and its change, central-bank gold reserves and buying, the largest gold fund\'s holdings, and futures positioning',
    datasets: { gold: GOLD_MARKET },
  },
  {
    tool: 'get_consumer_prices',
    catalog: 'Food and grocery prices: supermarket shelf prices and a basket index for the United Arab Emirates, and the FAO world food price index (cereals, vegetable oils, meat, dairy, sugar). Use it for any question about food prices, in any country',
    datasets: { food_prices: CONSUMER_PRICES },
  },
  {
    tool: 'get_tariff_averages',
    catalog: 'Import tariff rates: the average tariff a country applies to imports, by year, for about 165 countries, and the effective United States tariff rate. Use it for any question about a tariff rate',
    datasets: { tariffs: TARIFFS },
  },
  {
    tool: 'get_oil_trade_series',
    catalog: 'Oil volumes by country in barrels a day: how much crude a country imports, exports, produces and refines, its fuel demand, and which exporters supply it. Not prices, and not stock or inventory levels',
    datasets: { oil_trade: OIL_TRADE },
  },
  {
    tool: 'get_chokepoint_dependencies',
    catalog: 'Which countries depend on a named chokepoint for their imports, and for which commodities (Malacca, Hormuz, Suez, Bab el-Mandeb, Panama, Bosphorus, Gibraltar, Taiwan Strait, Cape of Good Hope). Not live ship traffic',
    datasets: { dependencies: CHOKEPOINT_DEPENDENCIES },
  },
  {
    tool: 'get_conflict_events',
    catalog: 'Armed conflict deaths and events recorded by the Uppsala Conflict Data Program: how many were killed, events per month, which countries are at war, the newest recorded clashes',
    datasets: { events: CONFLICT_EVENTS },
  },
  {
    tool: 'get_positive_events',
    catalog: 'Good news: positive, uplifting, science and nature headlines from good-news publishers',
    datasets: { good_news: GOOD_NEWS },
  },
  {
    tool: 'get_hotspot_escalation',
    catalog: 'Escalation level, 1 to 5, of 29 watched geopolitical hotspots such as Tehran, Taipei, Kyiv and the Sahel: which are most escalated and what drives each level',
    datasets: { levels: HOTSPOT_ESCALATION },
  },
  {
    tool: 'get_keyword_spikes',
    catalog: 'Which words and names are spiking in news headlines right now: terms in far more stories in the last 2 hours than usual',
    datasets: { spikes: KEYWORD_SPIKES },
  },
  {
    tool: 'compute_energy_shock',
    catalog: 'What-if scenario: how a closure of Hormuz, Malacca, Suez or Bab el-Mandeb would hit one named country\'s oil, fuel and gas supply, and how long its stocks would last',
    datasets: { scenario: ENERGY_SHOCK },
  },
  // Kept last. With twelve tools listed after it, the routing model added it to "Are there more US tankers and AWACS
  // in the air than usual?" in 8 of 8 runs and once picked it alone, and its worldwide flight count was then given as
  // the answer. Listed last, as it was before those twelve, that question picks military posture alone.
  {
    tool: 'get_temporal_anomalies',
    catalog: 'Whether worldwide activity is unusual against its normal baseline right now: news volume, military flights, vessel counts, vessel tracking gaps, fire detections',
    datasets: { anomalies: TEMPORAL_ANOMALIES },
  },
];

const TOOL_BY_NAME = new Map(ANALYST_DATA_TOOLS.map((t) => [t.tool, t]));

/** One router pick: a tool and the datasets of it the question needs. */
export interface DataToolPick {
  tool: string;
  datasets: readonly string[];
}

/** A router may pick this many tools. */
export const MAX_DATA_TOOL_PICKS = 3;

/**
 * The picks in a router reply, or null when the reply is not the JSON object
 * asked for. A tool or dataset that is not in the table is dropped: the reply
 * is model output, and only names from the table may choose a block.
 */
export function parseDataToolPicks(reply: unknown): DataToolPick[] | null {
  let parsed = reply;
  if (typeof reply === 'string') {
    const start = reply.indexOf('{');
    const end = reply.lastIndexOf('}');
    if (start < 0 || end <= start) return null;
    try {
      parsed = JSON.parse(reply.slice(start, end + 1));
    } catch {
      return null;
    }
  }
  if (!isRow(parsed) || !Array.isArray(parsed.tools)) return null;
  // A tool maps to the datasets named for it, or to null for all of them.
  const picks = new Map<string, Set<string> | null>();
  for (const item of parsed.tools) {
    const tool = isRow(item) && typeof item.name === 'string' ? TOOL_BY_NAME.get(item.name.trim()) : undefined;
    if (!tool) continue;
    const named = isRow(item) && Array.isArray(item.datasets) ? item.datasets : [];
    const valid = named.flatMap((name) => (typeof name === 'string' && Object.prototype.hasOwnProperty.call(tool.datasets, name.trim()) ? [name.trim()] : []));
    // Names were given and none is this tool's: load nothing for it, not every dataset it has.
    if (named.length > 0 && valid.length === 0 && Object.keys(tool.datasets).length > 1) continue;
    const earlier = picks.get(tool.tool);
    // A pick of every dataset stays one when the reply names the tool again with a single dataset.
    if (valid.length === 0 || earlier === null) {
      picks.set(tool.tool, null);
      continue;
    }
    const datasets = earlier ?? new Set<string>();
    for (const name of valid) datasets.add(name);
    picks.set(tool.tool, datasets);
  }
  return [...picks.entries()].slice(0, MAX_DATA_TOOL_PICKS).map(([tool, datasets]) => ({ tool, datasets: datasets ? [...datasets] : [] }));
}

/** The blocks the picks load, in pick order, each once. */
export function pickedBlockDefinitions(picks: readonly DataToolPick[]): DatasetBlockDefinition[] {
  const defs = new Map<string, DatasetBlockDefinition>();
  for (const pick of picks) {
    const tool = TOOL_BY_NAME.get(pick.tool);
    if (!tool) continue;
    const names = pick.datasets.length ? pick.datasets : Object.keys(tool.datasets);
    for (const name of names) {
      const def = Object.prototype.hasOwnProperty.call(tool.datasets, name) ? tool.datasets[name] : undefined;
      if (def) defs.set(def.id, def);
    }
  }
  return [...defs.values()];
}

/** The tool list the router reads: one line per tool, with its dataset names when it has a choice. */
export function dataToolCatalog(): string {
  return ANALYST_DATA_TOOLS.map((t) => {
    const names = Object.keys(t.datasets);
    return `${t.tool}: ${t.catalog}${names.length > 1 ? ` | datasets: ${names.join(', ')}` : ''}`;
  }).join('\n');
}
