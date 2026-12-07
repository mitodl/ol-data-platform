import {
  JupyterFrontEnd,
  JupyterFrontEndPlugin
} from '@jupyterlab/application';
import {
  Dialog,
  ICommandPalette,
  showDialog,
  showErrorMessage
} from '@jupyterlab/apputils';
import { IDocumentManager } from '@jupyterlab/docmanager';
import { IFileBrowserFactory } from '@jupyterlab/filebrowser';
import { ReadonlyPartialJSONObject } from '@lumino/coreutils';

import { publishNotebook } from './publish';

const COMMAND = 'ol-notebook:publish';

/**
 * Adds "Publish notebook…" to the file browser's context menu for .py files
 * and to the command palette.
 */
const plugin: JupyterFrontEndPlugin<void> = {
  id: 'ol-notebook-jupyterlab:plugin',
  description:
    'JupyterLab command that publishes marimo notebooks with the notebook publisher',
  autoStart: true,
  requires: [IFileBrowserFactory],
  optional: [ICommandPalette, IDocumentManager],
  activate: (
    app: JupyterFrontEnd,
    browsers: IFileBrowserFactory,
    palette: ICommandPalette | null,
    documents: IDocumentManager | null
  ) => {
    const isNotebook = (path: string | undefined): path is string =>
      path !== undefined && path.endsWith('.py');

    // The one .py file selected in the file browser, as marimo's own
    // commands find their file.
    const selected = (): string | null => {
      const items = Array.from(
        browsers.tracker.currentWidget?.selectedItems() ?? []
      );
      if (items.length !== 1 || items[0].type === 'directory') {
        return null;
      }
      return isNotebook(items[0].path) ? items[0].path : null;
    };

    // The file open in the current tab, when it is a .py document.
    const current = (): string | null => {
      const widget = app.shell.currentWidget;
      const path = widget
        ? documents?.contextForWidget(widget)?.path
        : undefined;
      return isNotebook(path) ? path : null;
    };

    // The context menu acts on the selection; the palette on the current
    // tab first.
    const target = (args: ReadonlyPartialJSONObject): string | null =>
      args.fromPalette === true ? (current() ?? selected()) : selected();

    // The server publishes the file on disk, so offer to save unsaved edits
    // to it first; false when the user declines. A marimo editor tab is an
    // iframe of marimo's own server, which saves the file itself (after a
    // second, by default). Its JupyterLab context holds the copy loaded when
    // the tab opened and is never edited, so it is never dirty and is left
    // alone.
    const saved = async (path: string): Promise<boolean> => {
      if (documents === null) {
        return true;
      }
      const local = app.serviceManager.contents.localPath(path);
      const dirty = new Set(
        Array.from(app.shell.widgets('main'))
          .map(widget => documents.contextForWidget(widget))
          .filter(
            context => context?.localPath === local && context.model.dirty
          )
      );
      if (dirty.size === 0) {
        return true;
      }
      const result = await showDialog({
        title: 'Publish notebook',
        body: `${path} has unsaved changes. The published app would not include them.`,
        buttons: [
          Dialog.cancelButton(),
          Dialog.okButton({ label: 'Save and publish' })
        ]
      });
      if (!result.button.accept) {
        return false;
      }
      for (const context of dirty) {
        await context?.save();
      }
      return true;
    };

    app.commands.addCommand(COMMAND, {
      label: 'Publish notebook…',
      caption:
        'Publish this marimo notebook as an app behind MIT Open Learning Keycloak login',
      isVisible: args => args.fromPalette === true || selected() !== null,
      isEnabled: args => target(args) !== null,
      execute: async args => {
        const path = target(args);
        if (path === null) {
          return;
        }
        try {
          if (!(await saved(path))) {
            return;
          }
          await publishNotebook(path, app.serviceManager.serverSettings);
        } catch (error) {
          await showErrorMessage('Publish notebook', error as Error);
        }
      }
    });

    app.contextMenu.addItem({
      command: COMMAND,
      selector: '.jp-DirListing-item[data-isdir="false"]',
      rank: 51
    });
    palette?.addItem({
      command: COMMAND,
      category: 'marimo',
      args: { fromPalette: true }
    });
  }
};

export default plugin;
