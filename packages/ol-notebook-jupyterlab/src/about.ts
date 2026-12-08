import { Dialog, showDialog } from '@jupyterlab/apputils';
import { PageConfig } from '@jupyterlab/coreutils';
import { Widget } from '@lumino/widgets';

import { element } from './publish';

/**
 * The hover text of every Publish entry point. marimo run sends no code to
 * the browser, so viewers see code only where a cell displays it.
 */
export const PUBLISH_TOOLTIP =
  'Run this notebook as a web app at its own address, for anyone who can ' +
  'log in with MIT Open Learning Keycloak. Viewers see its outputs, not its ' +
  'code, unless a cell displays the code.';

/**
 * The publisher's "My published notebooks" page, which is served by the hub
 * next to this server, or null outside JupyterHub.
 */
function publishedNotebooksUrl(): string | null {
  const hubPrefix = PageConfig.getOption('hubPrefix');
  if (hubPrefix === '') {
    return null;
  }
  return `${hubPrefix.replace(/hub\/?$/, '')}services/notebook-publisher/`;
}

/**
 * Explain what publishing does; resolves true when the user chooses to
 * publish from the dialog.
 */
export async function showAboutPublishing(): Promise<boolean> {
  const body = new Widget();
  body.addClass('jp-OlNotebook-about');
  const points = element('ul');
  for (const text of [
    'Publishing runs the saved copy of this notebook as an app at its own ' +
      'web address, which you get when the publish finishes. Starting it ' +
      'can take a few minutes while it installs its dependencies.',
    'Anyone who can log in with MIT Open Learning Keycloak can open the ' +
      'app. They see its outputs and interactive elements, not its code ' +
      '(unless a cell displays the code), and its queries run as the person viewing it, with their data access ' +
      'rather than yours.',
    'Publishing again under the same name replaces the app with the new ' +
      'version.'
  ]) {
    points.append(element('li', text));
  }
  body.node.append(points);

  const url = publishedNotebooksUrl();
  if (url !== null) {
    const link = element('a', 'My published notebooks');
    link.href = url;
    link.target = '_blank';
    link.rel = 'noopener';
    const note = element(
      'p',
      'Your apps, their addresses and their status are on '
    );
    note.append(link, ', where you can also unpublish them.');
    body.node.append(note);
  }

  const result = await showDialog({
    title: 'What does Publish do?',
    body,
    buttons: [
      Dialog.cancelButton({ label: 'Close' }),
      Dialog.okButton({ label: 'Publish…' })
    ]
  });
  return result.button.accept;
}
