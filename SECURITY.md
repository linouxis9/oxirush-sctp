# Security policy

## Reporting a vulnerability

Report a vulnerability in private, through GitHub: on the
[Security tab](https://github.com/linouxis9/oxirush-sctp/security) of this
repository, choose **Report a vulnerability**. Do not open a public issue
for it.

Say in the report:

- the version or the commit of the crate, the Rust version, the target and
  the Linux version;
- the calls that show the problem and what the peer sends, as a test or a
  short program if you can;
- what happens and what you expected.

Examples of a vulnerability:

- a read or a write out of bounds;
- a descriptor that leaks or is closed twice;
- a message that is cut, joined to another or given to the wrong association;
- a peer that can make the memory grow without limit.

The answer comes in the report itself. A fix is released as a new version
of the crate, with an advisory that credits you unless you ask otherwise.

There is no bug bounty.

## Supported versions

Fixes go into the latest release. An older version gets none.

## What to know before reporting

The crate calls the SCTP sockets of the Linux kernel in `unsafe` code. Most of
it is in `src/internal/sys/`. Report a defect of the SCTP protocol itself to
the Linux kernel. The crate has not had a security audit.
