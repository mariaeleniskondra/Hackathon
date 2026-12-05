const path = require('path');
const childProcess = require('child_process');

// After a profile create / update / delete the ML results (similarity,
// partners) are out of date. We start the SAME trigger the sync uses
// (connectors/ml_trigger.py), but debounced: one start, DELAY_MS after the
// LAST change, so 10 quick edits give one run, not 10.
// ML_AUTO_RUN=1 in the root .env turns it on (ml_trigger.py checks it).
// Two runs never compute at once: run_ml.py takes a MySQL lock and a second
// run waits for the first (--wait). Here we also never start the trigger
// while the previous start is still in progress.

const ROOT_DIR = path.resolve(__dirname, '..', '..');
const TRIGGER_SCRIPT = path.join(ROOT_DIR, 'connectors', 'ml_trigger.py');
const DELAY_MS = Number(process.env.ML_DEBOUNCE_MS) || 5000;
const TRIGGER_TIMEOUT_MS = 60 * 1000;

// Runs ml_trigger.py. It only starts run_ml.py in the background and exits,
// so this returns in about a second. Resolves to the parsed JSON result.
function runTrigger() {
  const python = process.env.PYTHON_BIN || 'python3';
  return new Promise((resolve, reject) => {
    childProcess.execFile(
      python,
      [TRIGGER_SCRIPT],
      { cwd: ROOT_DIR, timeout: TRIGGER_TIMEOUT_MS, env: process.env },
      (error, stdout, stderr) => {
        if (error) {
          reject(new Error(`${error.message.split('\n')[0]} ${String(stderr).trim()}`.trim()));
          return;
        }
        try {
          resolve(JSON.parse(stdout));
        } catch (parseError) {
          reject(new Error(`unexpected output: ${String(stdout).trim()}`));
        }
      }
    );
  });
}

function describe(result) {
  const run = result && result.ml_run;
  if (!run) return 'not started (ML_AUTO_RUN is off)';
  if (!run.started) return `could not start: ${run.error}`;
  return `started, log: ${run.log}`;
}

function createMlScheduler({ delayMs = DELAY_MS, run = runTrigger, log = console.log } = {}) {
  let timer = null;
  let running = false;
  let again = false;

  function schedule(reason) {
    if (timer) clearTimeout(timer);
    timer = setTimeout(fire, delayMs);
    if (timer.unref) timer.unref(); // never keeps the process alive
    log(`[ml] ${reason}: ML run in ${delayMs / 1000}s`);
  }

  async function fire() {
    timer = null;
    if (running) {
      again = true; // start once more when the current start is done
      return;
    }
    running = true;
    try {
      log(`[ml] ML run ${describe(await run())}`);
    } catch (err) {
      console.error(`[ml] ML trigger failed: ${err.message}`);
    } finally {
      running = false;
      if (again) {
        again = false;
        schedule('profiles changed during the last start');
      }
    }
  }

  return { schedule };
}

const scheduler = createMlScheduler();

module.exports = {
  createMlScheduler,
  runTrigger,
  scheduleMlRun: (reason) => scheduler.schedule(reason),
};
