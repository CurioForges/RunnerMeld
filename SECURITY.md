# Security Policy

## Supported versions

RunnerMeld is in pre-alpha development. No release is currently designated as security-supported.

## Reporting a vulnerability

Use GitHub private vulnerability reporting for this repository when available. Do not open a public issue for an exploitable vulnerability.

Include the affected commit, impact, reproduction steps, and a minimal proof of concept. Do not include live credentials or other people's data.

## Credential safety

Never commit API tokens, Runner registration tokens, private keys, or `.env` files. Ordinary Atelier business messages are Durable by default and are not a secret-transfer channel. Use Provider-local secret injection and non-secret references instead.
