# Security Policy

## Reporting a Vulnerability

Please do not open a public GitHub issue for security vulnerabilities.

Report vulnerabilities privately through:

- **GitHub Security Advisories:** open a private advisory in this repository's **Security** tab.
- **Email:** [hello@symbiotic.build](mailto:hello@symbiotic.build).

Include the affected crate, reproduction steps, and impact. We will acknowledge the report and coordinate a fix before public disclosure.

## Scope

Security boundaries in scope include credential handling and redaction in `symbiotic-credential-process` and `symbiotic-gateway`, workspace path containment and sandbox tool limits in `symbiotic-harness`, caller/account admission and quota isolation, and egress proxy filtering.
