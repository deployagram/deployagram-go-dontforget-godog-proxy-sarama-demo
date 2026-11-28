package dontforget_test

import (
	"context"
	"os"
	"testing"

	kafkastack "github.com/deployagram/deployagram-go/kafka-stack"
)

var (
	brokers     []string
	registry_   string
	emailerDbl  *emailerDouble
)

func kafkaBrokers() []string { return brokers }
func registryURL() string    { return registry_ }
func emailerURL() string     { return emailerDbl.URL() }
func emailer() *emailerDouble { return emailerDbl }

// TestMain starts a Kafka broker, Schema Registry and the Emailer double for the package.
func TestMain(m *testing.M) {
	stack, err := kafkastack.Start(context.Background())
	if err != nil {
		os.Stderr.WriteString("could not start Kafka: " + err.Error() + "\n")
		os.Exit(1)
	}
	brokers = []string{stack.Bootstrap}
	registry_ = stack.RegistryURL
	double, err := startEmailerDouble("127.0.0.1:0")
	if err != nil {
		os.Stderr.WriteString(err.Error() + "\n")
		os.Exit(1)
	}
	emailerDbl = double
	code := m.Run()
	double.server.Close()
	stack.Stop()
	os.Exit(code)
}
