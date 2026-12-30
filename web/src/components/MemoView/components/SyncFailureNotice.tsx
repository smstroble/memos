import type { MutationOutboxRecord } from "@/lib/offline/mutation-outbox";
import type { OutboxItem } from "@/lib/offline/outbox";
import { syncFailureSentence } from "@/lib/offline/outbox-drain";
import { useTranslate } from "@/utils/i18n";

/**
 * Why a memo or queued mutation could not sync, and what to do about it, on the card itself:
 * a tooltip cannot be opened by touch, and this is the one state that needs the user.
 */
const SyncFailureNotice = ({ item }: { item: OutboxItem | MutationOutboxRecord }) => {
  const t = useTranslate();
  const state = "record" in item ? item.record.state : item.state;
  if (state !== "rejected") return null;
  return (
    <p role="status" className="w-full rounded-mu-md bg-mu-danger-soft px-3 py-2 mu-caption text-mu-text">
      {syncFailureSentence(item, t("offline.sync-failed-unknown"))} {t("offline.sync-failed-hint")}
    </p>
  );
};

export default SyncFailureNotice;
