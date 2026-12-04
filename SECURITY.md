# Security policy

ubusio parses data received from `ubusd` and from other ubus peers, so
malformed-input bugs (panics, unbounded allocation, hangs) are treated as
security issues.

## Supported versions

Only the latest release is supported.

## Reporting a vulnerability

Please report vulnerabilities privately, through GitHub's
["Report a vulnerability" form](https://github.com/ddffcczz/ubusio/security/advisories/new)
(Security tab of this repository). Do not put the details into a public
issue or pull request.

Helpful in a report:

- the ubusio version or commit;
- the Go version and `GOOS`/`GOARCH`, and the OpenWrt or `ubusd` version if
  `ubusd` is involved;
- what an attacker has to control (`ubusd`, another ubus peer, the input of
  your program) and what happens;
- a reproducer, such as a test or the bytes that trigger the problem.

Remove keys, passwords and other secrets from logs and captures.

## What to expect

An acknowledgement within a week. A fix for a confirmed vulnerability is
published in a new release; please keep the details private until then, and
we agree on the disclosure with you.
