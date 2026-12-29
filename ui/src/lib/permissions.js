import {useEffect, useState} from 'react';
import {apiFetch} from './session';

// The caller's effective permissions (GET /api/me/permissions): platform-wide
// grants plus per-pipeline scoped grants. Views use `can(permission,
// pipelineId?)` to hide/disable elements the caller cannot use instead of
// surfacing 403s. While loading (or on failure) `loaded` is false and `can`
// returns true — optimistic, so the console never flashes empty; the API
// still enforces every gate authoritatively.
export function usePermissions() {
  const [state, setState] = useState({loaded: false, platformWide: new Set(), scoped: new Map()});
  useEffect(() => {
    const controller = new AbortController();
    apiFetch('/api/me/permissions', {signal: controller.signal})
      .then(response => (response.ok ? response.json() : null))
      .then(data => {
        if (!data) return;
        setState({
          loaded: true,
          platformWide: new Set(Array.isArray(data.platform_wide) ? data.platform_wide : []),
          scoped: new Map(Object.entries(data.scoped || {}).map(([id, perms]) => [String(id), new Set(perms)])),
        });
      })
      .catch(() => {});
    return () => controller.abort();
  }, []);
  const can = (permission, pipelineId) => {
    if (!state.loaded) return true;
    if (state.platformWide.has(permission)) return true;
    if (pipelineId !== undefined && pipelineId !== null && pipelineId !== '') {
      return state.scoped.get(String(pipelineId))?.has(permission) === true;
    }
    return false;
  };
  // canAny reports whether the caller holds the permission at ANY scope
  // (platform-wide or any pipeline) — for nav visibility, where a scoped
  // grant is enough to show the entry.
  const canAny = permission => {
    if (!state.loaded) return true;
    if (state.platformWide.has(permission)) return true;
    for (const perms of state.scoped.values()) {
      if (perms.has(permission)) return true;
    }
    return false;
  };
  return {...state, can, canAny};
}
