# Security Policy

## Supported versions

Only the latest published release of `@pauldeng/node-red-contrib-nats-suite` is supported.

## Reporting a vulnerability

Do not open a public issue for security reports.

Use GitHub's private vulnerability reporting on this repository:

https://github.com/pauldeng/node-red-contrib-nats-suite/security/advisories/new

Include the affected version, the node type, and steps to reproduce. You will get a response on the advisory.

## Deploying the nodes safely

- **The NATS user's permissions are the real boundary for subjects.** The nodes check that a subject is well formed, not that a flow may use it. Give each Node-RED connection a NATS user that can publish and subscribe only to the subjects (and `$JS.API.*`, `$KV.*`, `$O.*` subjects) it needs. A flow author can choose any subject the user is allowed.
- **Credentials only in the credential fields** of the `nats-suite-server` node (user, password, token, JWT, NKey seed). They are stored encrypted by Node-RED (set `credentialSecret`). A server URL with `user:pass@` or `token@` is rejected, because the URL is exported with the flow, shown in the label, and printed in logs.
- **Rotate a credential that was in an exported URL.** Removing it from the flow does not remove it from copies, backups, or version control.
- Use TLS (`enableTLS`) for any connection that leaves a trusted network, and keep **Verify Server Certificate** on.
- **`object-put` in file mode reads `config.filePath` or `msg.filePath`.** A message from outside the flow can name any file the Node-RED user can read. Set the path in the node configuration, or validate `msg.filePath` upstream.
- The package starts no child process and writes no file. It reads the TLS files you name and the `object-put` file path.
- Run `nats-server` 2.15.4 or later (security fixes).
