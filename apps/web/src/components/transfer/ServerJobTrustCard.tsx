import { useEffect, useRef, useState, type ComponentProps } from "react";
import { fetchJob } from "../../lib/api";
import type { JobTrustScore } from "../../lib/jobTrustScore";
import type { JobProgress } from "../../lib/types";
import { isJobTerminal } from "../../lib/uiUtils";
import { JobTrustScoreCard } from "./JobTrustScoreCard";

type LoadedJob = Pick<JobProgress, "trust" | "status">;
type LoadJob = (jobId: string) => Promise<LoadedJob>;

function usableTrust(trust: JobProgress["trust"] | JobTrustScore | null | undefined): JobTrustScore | null {
  if (!trust || typeof trust.score !== "number" || !trust.grade || trust.grade === "pending" || !trust.next_action) {
    return null;
  }
  return trust as JobTrustScore;
}

/**
 * The result dashboard's trust card. The score is the job detail, or the
 * stream frame while that read is in flight. A thrown read, and a terminal
 * job whose detail has no usable trust, are retried once. With no stream
 * trust after that, or with no job id, the card says Trust unavailable.
 * A live job with no score yet stays Pending.
 */
export function ServerJobTrustCard({
  jobId,
  streamTrust,
  loadJob = fetchJob,
  ...card
}: {
  jobId?: string | null;
  streamTrust?: JobTrustScore | null;
  loadJob?: LoadJob;
} & Omit<ComponentProps<typeof JobTrustScoreCard>, "job" | "unavailable">) {
  const loadRef = useRef(loadJob);
  loadRef.current = loadJob;
  const id = String(jobId || "").trim();
  const [detail, setDetail] = useState<JobTrustScore | null>(null);
  const [unavailable, setUnavailable] = useState(!id);

  useEffect(() => {
    setDetail(null);
    setUnavailable(!id);
    if (!id) return;
    let cancelled = false;
    const run = async () => {
      for (let attempt = 0; attempt < 2; attempt += 1) {
        if (cancelled) return;
        try {
          const job = await loadRef.current(id);
          if (cancelled) return;
          const trust = usableTrust(job.trust);
          if (trust) {
            setDetail(trust);
            setUnavailable(false);
            return;
          }
          if (!isJobTerminal(job.status)) {
            setDetail(null);
            setUnavailable(false);
            return;
          }
        } catch {
          if (cancelled) return;
        }
      }
      if (!cancelled) setUnavailable(true);
    };
    void run();
    return () => {
      cancelled = true;
    };
  }, [id]);

  if (!id) return <JobTrustScoreCard job={{}} unavailable {...card} />;
  const stream = usableTrust(streamTrust);
  if (detail) return <JobTrustScoreCard job={{ trust: detail }} {...card} />;
  if (stream) return <JobTrustScoreCard job={{ trust: stream }} {...card} />;
  if (unavailable) return <JobTrustScoreCard job={{}} unavailable {...card} />;
  return <JobTrustScoreCard job={{}} {...card} />;
}
