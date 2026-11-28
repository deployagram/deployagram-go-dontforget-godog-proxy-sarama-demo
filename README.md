# Deployagram Go Don't Forget Demo (godog, Gherkin, Proxy, sarama)

Don't Forget tested with **Godog** (Cucumber for Go). It is a sarama Kafka consumer group and an HTTP client to the Emailer. The Emailer is an `httptest` double, reached through the Deployagram HTTP Proxy. The scenarios are in `features/email_book_suggestions.feature`.

## Build

```bash
GOWORK=off go build ./...
```

## Run the tests

```bash
set -a; source .env; set +a
go test ./test -v
```

## Git history

1. `Add failing Gherkin scenarios for Don't Forget (sarama)`
2. `Add the Don't Forget application (sarama); the Gherkin scenarios pass`
3. `Instrument the Don't Forget tests with Deployagram`: the Proxy routes the Emailer calls to the double, `kafka-sarama` reports each message before the handler runs, and `deployagram-go/godog` marks each scenario.

## Known limits

* The `deployagram-go` packages are pinned to their published versions, so this repository can be checked out alone.

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.
