import {
  Clipboard,
  Dialog,
  InputDialog,
  Notification,
  showDialog,
  showErrorMessage
} from '@jupyterlab/apputils';
import { URLExt } from '@jupyterlab/coreutils';
import { ServerConnection } from '@jupyterlab/services';
import { Widget } from '@lumino/widgets';

import { requestAPI } from './request';

/**
 * A publish as the server extension reports it (routes.PublishJob).
 */
export interface IPublishJob {
  id: string;
  path: string;
  name: string;
  state: 'checking' | 'publishing' | 'published' | 'failed';
  updated: boolean | null;
  url: string | null;
  git_commit_recorded: boolean | null;
  message: string | null;
  finished_at: number | null;
}

/**
 * What the dialog shows: the job, or "unknown" once the server can no longer
 * say how it went.
 */
interface IProgress {
  job: IPublishJob;
  state: IPublishJob['state'] | 'unknown';
  /**
   * Set while polls fail, e.g. while the server restarts.
   */
  unreachable: boolean;
}

const POLL_INTERVAL_MS = 2000;
/**
 * How long polls may keep failing before the dialog stops waiting. The
 * server's own wait ends in under 9 minutes: a 30s name lookup, a 60s
 * `marimo check` run on this server, then up to 420s for the publisher, which
 * covers the publisher's own check and the rollout.
 */
const MAX_UNREACHABLE_MS = 2 * 60 * 1000;
/**
 * How long the dialog waits in all, past the server's own wait, in case the
 * server's thread never reports an end.
 */
const MAX_WAIT_MS = 10 * 60 * 1000;

const KEYCLOAK_NOTE =
  'The app is served to anyone who can log in with MIT Open Learning ' +
  'Keycloak, and its queries run as the person viewing it.';

function isRunning(state: IProgress['state']): boolean {
  return state === 'checking' || state === 'publishing';
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

export function element<K extends keyof HTMLElementTagNameMap>(
  tag: K,
  text?: string
): HTMLElementTagNameMap[K] {
  const node = document.createElement(tag);
  if (text !== undefined) {
    node.textContent = text;
  }
  return node;
}

/**
 * The body of the publish dialog: progress while the publish runs, then the
 * app's URL or why it failed.
 */
class PublishProgress extends Widget {
  constructor(progress: IProgress) {
    super();
    this.addClass('jp-OlNotebook-publish');
    this._started = Date.now();
    this._ticker = window.setInterval(() => this._tick(), 1000);
    this.render(progress);
  }

  dispose(): void {
    window.clearInterval(this._ticker);
    super.dispose();
  }

  render(progress: IProgress): void {
    const { job, state } = progress;
    this.node.replaceChildren();
    if (isRunning(state)) {
      this.node.append(element('p', this._runningText(progress)));
      this.node.append(element('progress'));
      this._elapsed = element('p');
      this.node.append(this._elapsed);
      this._tick();
      if (progress.unreachable) {
        this.node.append(
          element('p', "Can't reach your server at the moment; still trying.")
        );
      }
      this.node.append(
        element(
          'p',
          'Closing this dialog does not stop the publish. A notification ' +
            'says how it went.'
        )
      );
      return;
    }
    window.clearInterval(this._ticker);
    if (state === 'published' && job.url !== null) {
      this.node.append(element('p', `Published ${job.name}. ${KEYCLOAK_NOTE}`));
      this.node.append(urlRow(job.url));
      if (job.git_commit_recorded === false) {
        this.node.append(
          element(
            'p',
            "The app records no git commit, because the notebook isn't " +
              'committed as it is on disk. Commit it (the Git panel) and ' +
              'publish again to record one.'
          )
        );
      }
    } else if (state === 'unknown') {
      this.node.append(
        element(
          'p',
          `Lost track of publishing ${job.name}. It may still finish: ` +
            `check with \`ol-notebook status ${job.name}\` in a terminal.`
        )
      );
    } else {
      this.node.append(element('p', `Publishing ${job.name} failed:`));
      this.node.append(element('pre', job.message ?? 'No reason given.'));
    }
  }

  private _runningText({ job, state }: IProgress): string {
    if (state === 'checking') {
      return `Checking ${job.path} before publishing it as ${job.name}…`;
    }
    const action = job.updated
      ? `Publishing a new version of ${job.name}`
      : `Publishing ${job.name}`;
    return (
      `${action}. This waits for the app to start, which can take a few ` +
      'minutes while it installs its dependencies…'
    );
  }

  private _tick(): void {
    if (this._elapsed === null) {
      return;
    }
    const seconds = Math.floor((Date.now() - this._started) / 1000);
    const clock = `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, '0')}`;
    this._elapsed.textContent = `Elapsed: ${clock}`;
  }

  private _started: number;
  private _ticker: number;
  private _elapsed: HTMLParagraphElement | null = null;
}

function urlRow(url: string): HTMLElement {
  const row = element('div');
  row.classList.add('jp-OlNotebook-publish-url');
  const field = element('input');
  field.readOnly = true;
  field.value = url;
  field.addEventListener('focus', () => field.select());
  const copy = element('button', 'Copy');
  copy.classList.add('jp-Button', 'jp-mod-styled', 'jp-mod-reject');
  copy.addEventListener('click', () => {
    Clipboard.copyToSystem(url);
    copy.textContent = 'Copied';
  });
  const open = element('a', 'Open');
  open.href = url;
  open.target = '_blank';
  open.rel = 'noopener noreferrer';
  row.append(field, copy, open);
  return row;
}

/**
 * Ask for the app name and start the publish.
 *
 * @returns The started job, or null if the user cancelled.
 */
async function start(
  path: string,
  settings: ServerConnection.ISettings
): Promise<IPublishJob | null> {
  const query = URLExt.objectToQueryString({ path });
  let { name } = await requestAPI<{ name: string }>(
    `default-name${query}`,
    settings
  );
  for (;;) {
    const answer = await InputDialog.getText({
      title: 'Publish notebook',
      label: `App name for ${path}. ${KEYCLOAK_NOTE}`,
      text: name,
      okLabel: 'Publish'
    });
    if (!answer.button.accept || answer.value === null) {
      return null;
    }
    name = answer.value.trim();
    try {
      return await requestAPI<IPublishJob>('publish', settings, {
        method: 'POST',
        body: JSON.stringify({ path, name })
      });
    } catch (error) {
      // A name the publisher would refuse: say why and ask again.
      if (
        error instanceof ServerConnection.ResponseError &&
        error.response.status === 400
      ) {
        await showErrorMessage('Publish notebook', error.message);
        continue;
      }
      throw error;
    }
  }
}

/**
 * Poll the server extension until the publish finishes or the server can no
 * longer say how it went.
 */
async function follow(
  job: IPublishJob,
  settings: ServerConnection.ISettings,
  onUpdate: (progress: IProgress) => void
): Promise<IProgress> {
  let progress: IProgress = { job, state: job.state, unreachable: false };
  let unreachableSince: number | null = null;
  const startedAt = Date.now();
  while (isRunning(progress.state)) {
    await sleep(POLL_INTERVAL_MS);
    try {
      const latest = await requestAPI<IPublishJob>(
        `publish/${job.id}`,
        settings
      );
      unreachableSince = null;
      progress = { job: latest, state: latest.state, unreachable: false };
    } catch (error) {
      // The server restarted, so the thread running the publish is gone.
      const forgotten =
        error instanceof ServerConnection.ResponseError &&
        error.response.status === 404;
      unreachableSince ??= Date.now();
      const givenUp = Date.now() - unreachableSince > MAX_UNREACHABLE_MS;
      progress = {
        job: progress.job,
        state: forgotten || givenUp ? 'unknown' : progress.state,
        unreachable: true
      };
    }
    if (isRunning(progress.state) && Date.now() - startedAt > MAX_WAIT_MS) {
      progress = { ...progress, state: 'unknown' };
    }
    onUpdate(progress);
  }
  return progress;
}

function notify(progress: IProgress): void {
  const { job } = progress;
  const details = {
    label: 'Details',
    callback: () =>
      void showDialog({
        title: 'Publish notebook',
        body: new PublishProgress(progress),
        buttons: [Dialog.okButton({ label: 'Close' })]
      })
  };
  if (progress.state === 'published' && job.url !== null) {
    const url = job.url;
    Notification.success(`Published ${job.name} at ${url}`, {
      autoClose: false,
      actions: [
        { label: 'Copy URL', callback: () => Clipboard.copyToSystem(url) },
        details
      ]
    });
  } else {
    const summary =
      progress.state === 'failed'
        ? `Publishing ${job.name} failed.`
        : `Lost track of publishing ${job.name}.`;
    Notification.error(summary, {
      autoClose: false,
      actions: [details]
    });
  }
}

/**
 * Run the "Publish notebook…" flow for one notebook: ask for the app name,
 * start the publish, and show its progress until it finishes.
 *
 * @param path The notebook, relative to the server's root directory.
 * @param settings The server connection settings.
 */
export async function publishNotebook(
  path: string,
  settings: ServerConnection.ISettings
): Promise<void> {
  const job = await start(path, settings);
  if (job === null) {
    return;
  }
  const body = new PublishProgress({
    job,
    state: job.state,
    unreachable: false
  });
  const dialog = new Dialog({
    title: 'Publish notebook',
    body,
    buttons: [Dialog.okButton({ label: 'Close' })]
  });
  let open = true;
  void dialog.launch().then(() => {
    open = false;
  });
  const progress = await follow(job, settings, update => {
    if (open) {
      body.render(update);
    }
  });
  if (open) {
    body.render(progress);
  } else {
    notify(progress);
  }
}
