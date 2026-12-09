# Security policy

## Reporting vulnerabilities

Report vulnerabilities privately through GitHub's
[private vulnerability reporting form](https://github.com/narada-sh/narada/security/advisories/new),
also available from the repository's **Security** tab under **Report a
vulnerability**. Keep exploitable details out of public issues, pull
requests, and discussions.

Include the affected version, environment, impact, and a minimal
reproduction with dummy data. Coordinate disclosure with maintainers so they
have an opportunity to investigate and address the issue.
[About private vulnerability reporting](https://docs.github.com/en/code-security/security-advisories/guidance-on-reporting-and-writing-information-about-vulnerabilities/privately-reporting-a-security-vulnerability)

## Credentials and logs

Keep credentials out of Git, documentation examples, test fixtures,
container layers, and reports. Keep local secrets outside the repository
and rotate any credentials that have been exposed. Logs should omit
authorization headers, keys, URLs with secret query values, prompts, and
response content.

## Dependency security

The CI policy runs `cargo deny check` to evaluate dependency advisories
and licenses. Keep the executable's lockfile in version control and review
dependency and feature changes. Investigate advisories and prefer upgrades
or removal of affected dependencies. Track any justified exception with its
scope, rationale, and review plan. [RustSec](https://rustsec.org/)

## Milestone 1 limitations

Milestone 1 is for development and evaluation. It binds to loopback by
default and exposes process health, readiness, and version over plain HTTP.
It does not implement authentication, TLS termination, or production
inference security. Keep the service on a trusted local interface.
