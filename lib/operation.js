'use strict';

// An all-uppercase msg.operation is the result label of an earlier node, not a
// command: the node then uses its dialog.
function command(msg) {
  const op = msg.operation;
  return typeof op === 'string' && op === op.toUpperCase() ? undefined : op;
}

// A dialog default (or an empty field) means "no name chosen": msg can name the
// target.
const DEFAULTS = { stream: 'default-stream', consumer: 'default-consumer' };

// Guard for operations that can not be undone. `dialog` maps a msg property to
// the configured name. Returns an Error with code TARGET_MISMATCH, or null.
function checkTarget(msg, dialog) {
  for (const [key, chosen] of Object.entries(dialog)) {
    const named = msg[key];
    if (!named || !chosen || chosen === DEFAULTS[key] || named === chosen)
      continue;
    return Object.assign(
      new Error(
        `msg.${key} "${named}" is not the configured ${key} "${chosen}". ` +
          `Nothing changed. Delete msg.${key} before this node, or change the node.`
      ),
      { code: 'TARGET_MISMATCH' }
    );
  }
  return null;
}

module.exports = { command, checkTarget };
