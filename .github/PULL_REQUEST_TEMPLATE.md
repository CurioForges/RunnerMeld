## Summary

<!-- Describe the change and its motivation. -->

## Contract impact

- [ ] No aligned domain contract change
- [ ] `docs/运行器集群契约-v1.md` is updated

## Verification

- [ ] `python3 -m compileall -q src`
- [ ] `python3 -m unittest discover -s tests -v`
- [ ] `atelier-kernel --check ./kernel_boot.json`
- [ ] End-to-end behavior is described, if applicable

## Security

- [ ] No plaintext credentials, tokens, private keys, or sensitive runtime state are included
