import { useLayoutEffect, useState } from "./vendor/htm-preact.js";

const refreshInterval = 30_000;
const requestDeadline = 20_000;
const connectionError = { message: "Cannot reach the server. Retrying automatically." };

export function alertsPath({ filter, receiver, silenced, inhibited }) {
  const query = new URLSearchParams({ silenced, inhibited });
  if (filter.trim()) query.set("filter", filter);
  if (receiver) query.set("receiver", receiver);
  return `alerts/groups?${query}`;
}

export function useApiResource(path) {
  const [result, setResult] = useState({ data: null, error: null, loading: true });
  useLayoutEffect(() => watchApiResource(path, setResult), [path]);
  return result;
}

export function watchApiResource(path, setResult) {
  let timer;
  let request;
  let deadline;

  function cancelRequest() {
    clearTimeout(deadline);
    request?.abort();
    request = undefined;
  }

  function reportError(error) {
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
        if (!signal.aborted) setResult({ data, error: null, loading: false });
        return;
      }

      const body = await response.json().catch(() => null);
      const message = typeof body === "string" ? body : `Server returned HTTP ${response.status}.`;
      if (!signal.aborted) reportError({ status: response.status, message });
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
      timer = setInterval(load, refreshInterval);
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
