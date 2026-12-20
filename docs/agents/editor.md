# Editor

The runtime `.js` and the editor `.html` share no code. Each key in `defaults` needs a `node-input-*` control (or `node-config-input-*`). Each control needs a default. `npm run check:docs` also needs each option in the node help.

Put credentials in Node-RED credentials, not in exported properties.

Use the Node-RED 5 theme variables (`--red-ui-*`). Do not use hex colors for backgrounds or text. They break the dark theme.

The help is `text/markdown`. Keep it equal to the real operations, defaults, and errors. Give each hard option one explanation, one example, and one link to docs.nats.io. Write in simplified technical English: short sentences, active voice, one meaning for each word.

Do not add a config-node picker for a type that does not exist.

The editor defaults apply to new nodes only. Old flow JSON is not filled in. The project keeps no legacy fallback.

After a `.html` change, reload the editor with `Ctrl+Shift+R` and look at both themes. A DOM assertion is not visual proof.
