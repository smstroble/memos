/**
 * The local bytes of attachments that belong to an unsent memo, as object URLs. Such an
 * attachment has its final name (`attachments/<id>`) before it has uploaded, so anything
 * that builds an attachment URL asks here first and shows the file from the browser.
 */
const urls = new Map<string, string>();
let version = 0;
const listeners = new Set<() => void>();

function notify() {
  version++;
  for (const listener of listeners) listener();
}

export function subscribePendingFiles(listener: () => void): () => void {
  listeners.add(listener);
  return () => {
    listeners.delete(listener);
  };
}

export const getPendingFilesVersion = (): number => version;

/**
 * How long a local URL stays loadable after it stops being handed out. Views memoize the
 * URLs they computed, so an image may still point at the local copy for a moment after the
 * server has the file; revoking at once would break it.
 */
const REVOKE_DELAY_MS = 60_000;

/** The local URL of an attachment that has not uploaded yet, or undefined for any other. */
export const getPendingFileUrl = (attachmentName: string): string | undefined => urls.get(attachmentName);

export function setPendingFile(attachmentName: string, blob: Blob) {
  releasePendingFile(attachmentName);
  try {
    urls.set(attachmentName, URL.createObjectURL(blob));
    notify();
  } catch {
    // No object URLs here: the file shows as broken until it has uploaded, and still sends.
  }
}

const pendingRevocations = new Map<string, ReturnType<typeof setTimeout>>();

function revokeUrl(url: string) {
  const timer = pendingRevocations.get(url);
  if (timer !== undefined) {
    clearTimeout(timer);
    pendingRevocations.delete(url);
  }
  try {
    URL.revokeObjectURL(url);
  } catch {
    // Nothing to release.
  }
}

/**
 * Stops handing out the local URL, so every URL built from now on is the server's. The
 * bytes behind it are let go a little later, for the views still showing it, unless
 * `immediate` is set (sign-out or account switch).
 */
export function releasePendingFile(attachmentName: string, immediate = false) {
  const url = urls.get(attachmentName);
  if (!url) return;
  urls.delete(attachmentName);
  notify();
  if (immediate) {
    revokeUrl(url);
  } else {
    const timer = setTimeout(() => revokeUrl(url), REVOKE_DELAY_MS);
    pendingRevocations.set(url, timer);
  }
}

export function releaseAllPendingFiles(immediate = false) {
  for (const name of [...urls.keys()]) releasePendingFile(name, immediate);
  if (immediate) {
    for (const url of [...pendingRevocations.keys()]) revokeUrl(url);
  }
}
