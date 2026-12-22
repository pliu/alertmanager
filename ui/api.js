import { useLayoutEffect, useState } from "./vendor/htm-preact.js";

const refreshInterval = 30_000;
const requestDeadline = 20_000;
const connectionError = { message: "Cannot reach the server. Retrying automatically." };

export function alertParams({ filter, node, silenced, inhibited, team, synthetic = false }) {
  // Include dual-suppressed alerts when either checkbox is selected.
  const query = new URLSearchParams({ silenced, inhibited, either: true, synthetic });
  if (team) query.set("team", team);
  if (filter.trim()) query.set("filter", filter);
  if (node) query.set("node", node);
  return query;
}

export function useApiResource(path, { clearOnNotFound = false, interval = refreshInterval } = {}) {
  const [result, setResult] = useState({ data: null, error: null, loading: true });
  const [revision, setRevision] = useState(0);
  useLayoutEffect(() => watchApiResource(path, setResult, clearOnNotFound, interval), [path, revision, clearOnNotFound, interval]);
  return { ...result, reload: () => setRevision(value => value + 1) };
}

async function responseError(response) {
  if (response.status === 401) return { status: 401, message: "Sign in to continue." };
  const body = await response.json().catch(() => null);
  const message = typeof body === "string" ? body : `Server returned HTTP ${response.status}.`;
  return { status: response.status, message };
}

export async function requestApi(path, { method, body, signal } = {}) {
  const deadline = AbortSignal.timeout(requestDeadline);
  try {
    const response = await fetch(`./api/v2/${path}`, {
      method,
      redirect: method && method !== "GET" ? "error" : "follow",
      body: JSON.stringify(body),
      headers: body === undefined ? undefined : { "Content-Type": "application/json" },
      signal: signal ? AbortSignal.any([signal, deadline]) : deadline,
      cache: "no-store",
    });
    if (!response.ok) return { error: await responseError(response) };
    return { data: method === "DELETE" ? null : await response.json() };
  } catch {
    return { error: { message: "Cannot reach the server." } };
  }
}

export async function saveSilence(body, signal) {
  const result = await requestApi("silences", { method: "POST", body, signal });
  if (result.error) return result;
  const id = result.data?.silenceID;
  if (typeof id !== "string" || !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i.test(id) ||
      (body.id && id !== body.id)) {
    return { error: { message: "Could not confirm the save. Check the silence list before retrying." } };
  }
  return result;
}

export function watchApiResource(path, setResult, clearOnNotFound = false, interval = refreshInterval) {
  if (path == null) return;
  let timer;
  let request;
  let deadline;

  function cancelRequest() {
    clearTimeout(deadline);
    request?.abort();
    request = undefined;
  }

  function reportError(error) {
    if (error.status === 401 || error.status === 403 || (clearOnNotFound && error.status === 404)) {
      setResult({ data: null, error, loading: false });
      return;
    }
    setResult(previous => ({
      ...previous,
      error,
      loading: false,
    }));
  }

  async function load() {
    if (document.hidden || request) return;

    const controller = new AbortController();
    const { signal } = controller;
    request = controller;
    deadline = setTimeout(() => {
      cancelRequest();
      reportError(connectionError);
    }, requestDeadline);

    try {
      const response = await fetch(`./api/v2/${path}`, { signal, cache: "no-store" });
      if (response.ok) {
        const data = await response.json();
        if (!signal.aborted) setResult({ data, error: null, loading: false, updatedAt: new Date().toISOString(), loadedPath: path });
        return;
      }

      const error = await responseError(response);
      if (!signal.aborted) reportError(error);
    } catch {
      if (!signal.aborted) reportError(connectionError);
    } finally {
      if (request === controller) {
        clearTimeout(deadline);
        request = undefined;
      }
    }
  }

  function syncVisibility() {
    clearInterval(timer);
    if (document.hidden) {
      cancelRequest();
    } else {
      load();
      timer = setInterval(load, interval);
    }
  }

  setResult(previous => ({ ...previous, error: null, loading: true }));
  document.addEventListener("visibilitychange", syncVisibility);
  syncVisibility();
  return () => {
    document.removeEventListener("visibilitychange", syncVisibility);
    clearInterval(timer);
    cancelRequest();
  };
}

// Zero results have one valid offset. During a refresh only clamp against
// totals for the requested scope, never against the preceding response.
export function pageOffset(offset, size, total) {
  if (total == null || offset < total) return offset;
  return total === 0 ? 0 : Math.floor((total - 1) / size) * size;
}

export function usePage(base, size, { members = false, clearOnNotFound = false } = {}) {
  const [page, setPage] = useState({ base, offset: 0 });
  const offset = base === page.base ? page.offset : 0;
  const setOffset = value => setPage({ base, offset: value });
  const params = members ? { limit: 1, memberLimit: size, memberOffset: offset } : { limit: size, offset };
  const path = base + "&" + new URLSearchParams(params);
  const resource = useApiResource(path, { clearOnNotFound });
  const loaded = resource.loadedPath === path;
  const data = loaded ? resource.data : null;
  const total = members && data ? data.items[0]?.alertCount ?? 0 : data?.total;
  const target = pageOffset(offset, size, total);
  useLayoutEffect(() => {
    if (page.base !== base || target !== offset) setOffset(target);
  }, [base, page.base, target, offset]);
  return { ...resource, path, offset, setOffset, previous: resource.data,
    data: target === offset ? data : null, loading: resource.loading || target !== offset };
}
