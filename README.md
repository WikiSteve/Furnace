# Furnace

Furnace is a project for routing AI requests across providers while keeping a reliable record of which account served each request.

## What you can run

This first public release contains standalone Python components. It does not include a hosted endpoint, provider credentials, live account data or a deployable inference server.

[Account attribution](accounting/README.md) connects the account selected before sending to the completion recorded afterwards. Imagine two accounts serving the same model. If a request times out on the first account and succeeds on the second, the model name alone cannot tell you which quota to debit. Furnace keeps the account unknown when the evidence is ambiguous.

Run the offline tests from the project root with Python 3.11 or later.

```sh
python3 -B -m unittest discover -s accounting
```

All examples use synthetic records. A passing test does not establish live model availability or serving cost.

## Contributing

Use a branch based on main. Include a reproducer, the smallest useful fix and a regression test. Keep account identifiers, provider keys, prompts and production logs out of issues and pull requests. Follow each change through review, CI and merge before opening dependent work.

## Releases

Each release points to a tested commit on main. Release notes describe the components included, compatibility and remaining limitations. For rollback, restore the previous tagged source and run its tests before reconnecting it to any application.
