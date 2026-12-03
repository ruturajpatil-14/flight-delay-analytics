"use client";

import { useEffect, useState, useCallback } from "react";
import { parseManifest, parseTable } from "./data";
import type { Datasets, Manifest, TableName } from "./data";

type LoadState<T> = { state: "loading" } | { state: "ready"; data: T } | { state: "error"; message: string };
type Request<T> = () => Promise<T>;

const requests = new Map<string, Promise<unknown>>();

function cached<T>(key: string, load: Request<T>): Promise<T> {
  const existing = requests.get(key);
  if (existing) return existing as Promise<T>;
  const pending = load().catch(error => {
    requests.delete(key);
    throw error;
  });
  requests.set(key, pending);
  return pending;
}

async function json(path: string, init?: RequestInit): Promise<unknown> {
  const response = await fetch(path, init);
  if (!response.ok) throw new Error(`The data request returned HTTP ${response.status}.`);
  return response.json();
}

async function snapshotJson(path: string, expected: { bytes: number; sha256: string }): Promise<unknown> {
  const response = await fetch(path);
  if (!response.ok) throw new Error(`The data request returned HTTP ${response.status}.`);
  const bytes = await response.arrayBuffer();
  const wrongRelease = "The data file does not match this release. Reload the page to fetch the current snapshot.";
  if (bytes.byteLength !== expected.bytes) throw new Error(wrongRelease);
  // A browser left open during a deployment must not mix two data releases.
  if (globalThis.crypto?.subtle) {
    const digest = await crypto.subtle.digest("SHA-256", bytes);
    const hash = Array.from(new Uint8Array(digest), byte => byte.toString(16).padStart(2, "0")).join("");
    if (hash !== expected.sha256) throw new Error(wrongRelease);
  }
  return JSON.parse(new TextDecoder().decode(bytes));
}

function useRequest<T>(key: string | null, request: Request<T>) {
  const [result, setResult] = useState<{ key: string; value: LoadState<T> } | null>(null);
  const [attempt, setAttempt] = useState(0);
  useEffect(() => {
    if (!key) return;
    let active = true;
    cached(key, request)
      .then(data => {
        if (active) setResult({ key, value: { state: "ready", data } });
      })
      .catch((error: unknown) => {
        if (active) setResult({
          key, value: { state: "error", message: error instanceof Error ? error.message : "Data is unavailable." },
        });
      });
    return () => { active = false; };
  }, [key, request, attempt]);
  const retry = useCallback(() => {
    if (key) requests.delete(key);
    setResult(null);
    setAttempt(previous => previous + 1);
  }, [key]);

  const value: LoadState<T> = key && result?.key === key ? result.value : { state: "loading" };
  return { ...value, retry };
}

export function useManifest() {
  const load = useCallback(async () => parseManifest(await json("/data/manifest.json", { cache: "no-store" })), []);
  return useRequest("manifest", load);
}

export function useTable<K extends TableName>(manifest: Manifest | undefined, name: K, enabled = true) {
  const load = useCallback(async (): Promise<Datasets[K]> => {
    if (!manifest) throw new Error("The dataset manifest has not loaded.");
    const path = `/data/${name}.json?release=${encodeURIComponent(manifest.releaseId)}`;
    return parseTable(await snapshotJson(path, manifest.tables[name]), manifest, name);
  }, [manifest, name]);
  const key = manifest && enabled ? `${manifest.releaseId}:${name}` : null;
  return useRequest(key, load);
}
