import { useEffect, useState } from "react";

const decodePayload = (b64) => {
  if (!b64) return null;
  const bytes = Uint8Array.from(atob(b64), (c) => c.charCodeAt(0));
  const printable = bytes.every((b) => b === 9 || b === 10 || b === 13 || (b >= 32 && b < 127));
  if (printable) return { kind: "text", body: new TextDecoder().decode(bytes) };
  const hex = Array.from(bytes.slice(0, 512), (b) => b.toString(16).padStart(2, "0")).join(" ");
  return { kind: "hex", body: hex + (bytes.length > 512 ? ` … (${bytes.length} bytes)` : "") };
};

const formatBytes = (n) => {
  if (n == null) return "-";
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / 1024 / 1024).toFixed(1)} MB`;
};

const RESOLUTION_LABEL = {
  open: "open",
  release_requested: "release requested",
  verifying: "verifying fix…",
  released: "released",
  fix_not_deployed: "fix not deployed",
};

function ReleaseControls({ api, detail }) {
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState(null);
  const release = async (force) => {
    setBusy(true);
    setError(null);
    try {
      await api.post(`/incidents/${detail.job_id}/release`, { force });
    } catch (err) {
      setError(err.response?.data?.detail || "Release failed");
    }
    setBusy(false);
  };
  const state = detail.resolution;
  const canRelease = state === "open" || state === "fix_not_deployed";
  return (
    <div className="release">
      <span className={`badge resolution-${state}`}>{RESOLUTION_LABEL[state] || state}</span>
      {canRelease && detail.regression_test && (
        <button disabled={busy} onClick={() => release(false)} title="Runs the regression test against the deployed code first">
          Fix deployed? Verify and release
        </button>
      )}
      {canRelease && (
        <button className="secondary" disabled={busy} onClick={() => release(true)}>
          Release without verifying
        </button>
      )}
      {detail.resolution_note && <span className="muted"> {detail.resolution_note.slice(0, 200)}</span>}
      {error && <span className="status-error"> {error}</span>}
    </div>
  );
}

function IncidentDetail({ api, jobId }) {
  const [detail, setDetail] = useState(null);

  useEffect(() => {
    let cancelled = false;
    const load = () =>
      api.get(`/incidents/${jobId}`).then((res) => !cancelled && setDetail(res.data)).catch(() => {});
    load();
    const timer = setInterval(load, 3000);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [api, jobId]);

  if (!detail) return <div className="incident-detail">Loading…</div>;
  const minimized = decodePayload(detail.minimized_payload_b64);
  const report = detail.report || {};

  return (
    <div className="incident-detail">
      <ReleaseControls api={api} detail={detail} />
      <h4>Why job {detail.job_id} was quarantined</h4>
      <p>{detail.reason}</p>
      <table className="attempts-table">
        <thead>
          <tr>
            <th>#</th><th>Host</th><th>Pool</th><th>Outcome</th><th>Signature</th><th>Peak MB</th><th>P(poison)</th><th>Decision</th>
          </tr>
        </thead>
        <tbody>
          {detail.attempts.map((a) => (
            <tr key={a.attempt}>
              <td>{a.attempt}</td>
              <td>{a.host}</td>
              <td>{a.pool}</td>
              <td className={`kind-${a.kind}`}>{a.kind}{a.infra_suspected ? " (host)" : ""}</td>
              <td className="mono">{a.signature || "-"}</td>
              <td>{a.peak_rss_mb ?? "-"}</td>
              <td>{a.poison_p != null ? a.poison_p.toFixed(3) : "-"}</td>
              <td>{a.action}</td>
            </tr>
          ))}
        </tbody>
      </table>
      {detail.evidence && (
        <ul className="evidence">
          {detail.evidence.map((e) => (
            <li key={e.attempt}>
              <span className="mono">×{e.likelihood_ratio}</span> {e.note}
            </li>
          ))}
        </ul>
      )}

      <h4>
        Minimized input{" "}
        {detail.minimized_size != null &&
          `(${formatBytes(detail.original_size)} → ${formatBytes(detail.minimized_size)}, ${detail.minimizer_probes} sandbox runs)`}
      </h4>
      {minimized ? <pre className="mono payload">{minimized.body}</pre> : <p>{detail.triage_status === "duplicate" ? `Byte-identical to job ${detail.duplicate_of}; blocked at submission.` : "Minimizing…"}</p>}

      {report.summary && (
        <>
          <h4>
            Agent report{" "}
            {detail.regression_test && (
              <span className={`badge ${detail.test_verified ? "ok" : "warn"}`}>
                {detail.test_verified ? "regression test verified" : "test not verified"}
              </span>
            )}
          </h4>
          <p><strong>{report.summary}</strong></p>
          {report.root_cause && <p>{report.root_cause}</p>}
          {report.fix && <p>{report.fix}</p>}
          {report.patch_diff && (
            <>
              <h4>
                Proposed fix{" "}
                <span className={`badge ${report.fix_verified ? "ok" : "warn"}`}>
                  {report.fix_verified ? "fix verified" : "fix not verified"}
                </span>
              </h4>
              <p className="muted">
                {report.fix_verified
                  ? "Checked on a copy of the code: the regression test passes and normal inputs give the same results. Review it, then apply it with git apply."
                  : "This patch failed the checks; treat it as a starting point."}
              </p>
              <pre className="mono payload">{report.patch_diff}</pre>
            </>
          )}
          {detail.regression_test && (
            <details>
              <summary>Regression test</summary>
              <pre className="mono payload">{detail.regression_test}</pre>
            </details>
          )}
        </>
      )}
      {detail.triage_error && <p className="status-error">Triage error: {detail.triage_error}</p>}
    </div>
  );
}

export default function Incidents({ api }) {
  const [incidents, setIncidents] = useState([]);
  const [open, setOpen] = useState(null);

  useEffect(() => {
    const load = () => api.get("/incidents").then((res) => setIncidents(res.data)).catch(() => {});
    load();
    const timer = setInterval(load, 2000);
    return () => clearInterval(timer);
  }, [api]);

  return (
    <div className="incidents">
      <h3>Quarantined jobs</h3>
      {incidents.length === 0 ? (
        <p className="muted">No poison jobs caught yet.</p>
      ) : (
        <table>
          <thead>
            <tr>
              <th>Job</th><th>Handler</th><th>Signature</th><th>P(poison)</th><th>Triage</th><th>Status</th><th>Repro</th><th>Summary</th>
            </tr>
          </thead>
          <tbody>
            {incidents.map((i) => (
              <tr key={i.job_id} className="clickable" onClick={() => setOpen(open === i.job_id ? null : i.job_id)}>
                <td>{i.job_id}</td>
                <td>{i.handler}</td>
                <td className="mono">{i.signature || "-"}</td>
                <td>{i.poison_p?.toFixed(2)}</td>
                <td>{i.triage_status}</td>
                <td>{RESOLUTION_LABEL[i.resolution] || i.resolution}</td>
                <td>{i.minimized_size != null ? `${formatBytes(i.original_size)} → ${formatBytes(i.minimized_size)}` : "-"}</td>
                <td className="summary-cell">{i.summary || (i.duplicate_of ? `copy of job ${i.duplicate_of}` : "-")}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {open && <IncidentDetail api={api} jobId={open} />}
    </div>
  );
}
