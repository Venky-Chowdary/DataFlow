import { useEffect, useRef, useState, type ComponentProps } from "react";
import { fetchJob } from "../../lib/api";
import type { JobTrustScore } from "../../lib/jobTrustScore";
import type { JobProgress } from "../../lib/types";
import { JobTrustScoreCard } from "./JobTrustScoreCard";

type LoadJob = (jobId: string) => Promise<Pick<JobProgress, "trust">>;

function usableTrust(trust: JobProgress["trust"] | JobTrustScore | null | undefined): JobTrustScore | null {
  if (!trust || typeof trust.score !== "number" || !trust.grade || trust.grade === "pending" || !trust.next_action) {
    return null;
  }
  return trust as JobTrustScore;
}

/**
 * The result dashboard's trust card. The score is the job detail, or the
 * stream frame while that read is in flight. A failed read is retried once.
 * With no stream trust after that, the card says Trust unavailable.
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
  const [detail, setDetail] = useState<JobTrustScore | null>(null);
  const [unavailable, setUnavailable] = useState(false);

  useEffect(() => {
    const id = String(jobId || "").trim();
    setDetail(null);
    setUnavailable(false);
    if (!id) return;
    let cancelled = false;
    const run = async () => {
      for (let attempt = 0; attempt < 2; attempt += 1) {
        if (cancelled) return;
        try {
          const job = await loadRef.current(id);
          if (cancelled) return;
          const trust = usableTrust(job.trust);
          setDetail(trust);
          setUnavailable(false);
          return;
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
  }, [jobId]);

  const stream = usableTrust(streamTrust);
  if (detail) return <JobTrustScoreCard job={{ trust: detail }} {...card} />;
  if (stream) return <JobTrustScoreCard job={{ trust: stream }} {...card} />;
  if (unavailable) return <JobTrustScoreCard job={{}} unavailable {...card} />;
  return <JobTrustScoreCard job={{}} {...card} />;
}
