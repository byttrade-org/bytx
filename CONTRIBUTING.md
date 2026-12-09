# Contributing to bytx

Thanks for helping. Bug reports with a reproducible case are the most valuable contribution.

## Reporting a bug

Use the [bug report form](https://github.com/byttrade-org/bytx/issues/new?template=bug_report.yml) and include:

- bytx version (`python -c "import bytx; print(bytx.__version__)"`) and Python version
- exchange, market type (spot / perpetual) and whether you used `demo=True` or `paper=True`
- the smallest code that reproduces it and the full traceback

Never paste API keys or secrets. bytx keeps them out of error text and logs, but check your own output before posting.

## Requesting an exchange or a method

Use the [exchange request form](https://github.com/byttrade-org/bytx/issues/new?template=exchange_request.yml). Links to the exchange's official API docs speed things up.

## Pull requests

```bash
pip install -e ".[dev,ws]"
ruff check src examples
mypy
```

These are the same checks CI runs.

- Keep a PR to one change.
- Exchange rules are tested against response examples from the official exchange documentation; add the example you rely on.
- Run trading examples only on demo/testnet or paper accounts.

## License of contributions

bytx is distributed under the [BYTtrade Source-Available License](LICENSE). By opening a pull request you agree that your contribution is distributed under the same license.
