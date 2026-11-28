package dontforget_test

import (
	"context"
	"os"
	"testing"

	"github.com/deployagram/deployagram-go/environment"
	"github.com/deployagram/deployagram-go/gotest"
	kafkastack "github.com/deployagram/deployagram-go/kafka-stack"
)

var (
	brokers    []string
	registry_  string
	emailerDbl *emailerDouble
)

func kafkaBrokers() []string { return brokers }
func registryURL() string    { return registry_ }
func emailer() *emailerDouble { return emailerDbl }

// emailerURL is the Emailer as the application calls it: through the Proxy.
func emailerURL() string { return gotest.Environment().ProxyURL }

// TestMain starts the Collector and Proxy, then the Kafka stack, and the Emailer double on every interface so the Proxy
// can reach it through host.docker.internal.
func TestMain(m *testing.M) {
	os.Exit(gotest.MainWith(m, kafkastack.EnvironmentOptions(), startRun))
}

func startRun(ctx context.Context, env *environment.Environment) (func(), error) {
	stop, err := kafkastack.BeforeRun(ctx, env)
	if err != nil {
		return nil, err
	}
	brokers = []string{kafkastack.Current().Bootstrap}
	registry_ = kafkastack.Current().RegistryURL
	double, err := startEmailerDouble("0.0.0.0:0")
	if err != nil {
		stop()
		return nil, err
	}
	emailerDbl = double
	return func() { double.server.Close(); stop() }, nil
}
