# Security

**Please do not open a public issue for a vulnerability.** Report it privately under [Security → Report a vulnerability](https://github.com/tracova/tracova-agent/security/advisories/new). Say which version you use, what an attacker could do, and how to reproduce it.

Fixes go into the latest version; while the version is below 1.0, earlier ones are not patched.

The agent can read the server's disk and, through Docker's socket, its containers. The [README](README.md#safety) says how to give it less.

Never put a real key, password or customer data in an issue or a report. If one leaked, replace it first.
