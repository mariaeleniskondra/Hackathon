import { useState } from 'react';
import Pagination from '../components/Pagination.jsx';
import { fetchSources, fetchSyncLogs, runSync } from '../services/syncApi.js';
import useApi from '../services/useApi.js';

const PAGE_SIZE = 10;

// Times come from the API in UTC (ISO); show them in the browser's local time.
function formatTime(iso) {
  return iso ? new Date(iso).toLocaleString() : '—';
}

function StatusBadge({ status }) {
  if (!status) return <span className="badge">Never synced</span>;
  return <span className={`badge status-${status}`}>{status}</span>;
}

function counters(r) {
  return `${r.inserted} inserted, ${r.updated} updated, ${r.skipped} skipped, ${r.failed} rejected`;
}

// Turns the answer of POST /api/sync/:source (or its error) into a message for the card.
function describeResult(result, error) {
  if (error) {
    if (error.status === 409) {
      return { kind: 'busy', text: 'A sync is already running. Try again in a moment.' };
    }
    if (error.body && error.body.status === 'failed') {
      const r = error.body;
      return { kind: 'failed', text: `Failed: ${counters(r)}.`, detail: r.error_summary };
    }
    return { kind: 'failed', text: error.message };
  }
  const ml = result.ml_run && result.ml_run.started
    ? 'Recommendations will update shortly (ML run started).'
    : null;
  if (result.status === 'partial') {
    return { kind: 'partial', text: `Partial: ${counters(result)}.`, detail: result.error_summary, ml };
  }
  return { kind: 'success', text: `Success: ${counters(result)}.`, ml };
}

function SourceCard({ source, running, onSync, message }) {
  const last = source.last_sync;
  const isRunningHere = running && running.key === source.key;

  return (
    <article className="card sync-card">
      <div className="card-header">
        <h3>{source.name}</h3>
        <StatusBadge status={isRunningHere ? 'running' : last?.status} />
      </div>
      <p className="sync-count muted">
        <strong>{source.profile_count.toLocaleString()}</strong> profiles
      </p>
      <p className="small sync-last">
        Last sync: {last ? `${formatTime(last.finished_at || last.started_at)} (${last.mode})` : 'never'}
      </p>

      {source.syncable ? (
        <div className="sync-actions">
          <button disabled={!!running} onClick={() => onSync(source.key, 'full')}>Full Sync</button>
          <button className="secondary" disabled={!!running} onClick={() => onSync(source.key, 'incremental')}>Incremental Sync</button>
        </div>
      ) : (
        <p className="small muted">This source cannot be synced from here.</p>
      )}

      {isRunningHere && <p className="small" role="status">Running {running.mode} sync…</p>}
      {message && (
        <div className={`sync-message ${message.kind}`} role="status">
          <p className="small">{message.text}</p>
          {message.detail && <p className="small muted">{message.detail}</p>}
          {message.ml && <p className="small">{message.ml}</p>}
        </div>
      )}
    </article>
  );
}

export default function SyncPage() {
  // refresh: increase it to load the sources and the history again (after a sync).
  const [refresh, setRefresh] = useState(0);
  const [running, setRunning] = useState(null); // { key, mode } while a sync runs
  const [messages, setMessages] = useState({}); // source key -> last result message
  const [sourceFilter, setSourceFilter] = useState('');
  const [page, setPage] = useState(1);

  const sources = useApi((signal) => fetchSources({ signal }), [refresh]);
  const logs = useApi(
    (signal) => fetchSyncLogs({ source: sourceFilter, page, limit: PAGE_SIZE }, { signal }),
    [refresh, sourceFilter, page]
  );

  const sourceList = sources.data ? sources.data.results : [];
  const syncable = sourceList.filter((s) => s.syncable);

  async function handleSync(key, mode) {
    setRunning({ key, mode });
    setMessages((m) => ({ ...m, [key]: null }));
    let message;
    try {
      message = describeResult(await runSync(key, mode), null);
    } catch (error) {
      message = describeResult(null, error);
    }
    setMessages((m) => ({ ...m, [key]: message }));
    setRunning(null);
    setPage(1);
    setRefresh((r) => r + 1);
  }

  function changeFilter(value) {
    setSourceFilter(value);
    setPage(1);
  }

  return (
    <section>
      <header className="page-heading">
        <h1>Data synchronization</h1>
        <p>Manage directory sources and review synchronization results.</p>
      </header>

      <h2 className="section-title">Sources</h2>
      <p className="sync-intro muted small">
        Full sync reimports the entire source. Incremental sync imports changes since the last run.
        When ML auto-run is enabled, recommendations and clusters update after a sync.
      </p>
      {sources.loading && !sources.data && <p className="state muted" role="status">Loading sources…</p>}
      {sources.error && <p className="state error" role="alert">{sources.error.message}</p>}
      {!sources.loading && !sources.error && sources.data && sourceList.length === 0 && (
        <p className="state muted" role="status">No sources available.</p>
      )}
      <div className="grid source-grid">
        {sourceList.map((source) => (
          <SourceCard
            key={source.id}
            source={source}
            running={running}
            onSync={handleSync}
            message={messages[source.key]}
          />
        ))}
      </div>

      <section className="panel history-panel" aria-labelledby="sync-history">
        <div className="history-header">
          <h2 id="sync-history" className="section-title">Sync history</h2>
          <label className="filter inline">
            Source
            <select value={sourceFilter} onChange={(e) => changeFilter(e.target.value)}>
              <option value="">All sources</option>
              {syncable.map((s) => (
                <option key={s.key} value={s.key}>{s.name}</option>
              ))}
            </select>
          </label>
        </div>

        {logs.loading && <p className="state muted" role="status">Loading history…</p>}
        {logs.error && <p className="state error" role="alert">{logs.error.message}</p>}
        {logs.data && logs.data.results.length === 0 && <p className="state muted" role="status">No syncs yet.</p>}
        {logs.data && logs.data.results.length > 0 && (
          <div className="table-wrap" tabIndex={0} role="region" aria-labelledby="sync-history">
            <table className="sync-table" aria-labelledby="sync-history">
              <thead>
                <tr>
                  <th scope="col">#</th><th scope="col">Source</th><th scope="col">Mode</th><th scope="col">Status</th>
                  <th scope="col" className="numeric">Inserted</th><th scope="col" className="numeric">Updated</th><th scope="col" className="numeric">Skipped</th><th scope="col" className="numeric">Rejected</th>
                  <th scope="col">Started</th><th scope="col">Finished</th><th scope="col">Errors</th>
                </tr>
              </thead>
              <tbody>
                {logs.data.results.map((log) => (
                  <tr key={log.id}>
                    <td>{log.id}</td>
                    <td>{log.source}</td>
                    <td>{log.mode}</td>
                    <td><StatusBadge status={log.status} /></td>
                    <td className="numeric">{log.inserted}</td>
                    <td className="numeric">{log.updated}</td>
                    <td className="numeric">{log.skipped}</td>
                    <td className={log.failed > 0 ? 'numeric error' : 'numeric'}>{log.failed}</td>
                    <td>{formatTime(log.started_at)}</td>
                    <td>{formatTime(log.finished_at)}</td>
                    <td className="small">{log.error_summary || ''}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        )}
        {logs.data && (
          <Pagination page={logs.data.page} totalPages={logs.data.totalPages} onPageChange={setPage} />
        )}
      </section>
    </section>
  );
}
