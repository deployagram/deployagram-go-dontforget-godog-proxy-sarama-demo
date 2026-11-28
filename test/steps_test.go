package dontforget_test

import (
	"context"
	"fmt"
	"os"
	"time"

	"github.com/IBM/sarama"
	"github.com/cucumber/godog"
	"github.com/deployagram/deployagram-go-dontforget-godog-proxy-sarama-demo/dontforget"
	"github.com/deployagram/deployagram-go-dontforget-godog-proxy-sarama-demo/internal/registry"
	
)

// scenarioState is one scenario's consumer and topic.
type scenarioState struct {
	topic string
	app   *dontforget.App
}

func initializeScenario(sc *godog.ScenarioContext) {
	s := &scenarioState{}
	
	sc.Before(func(ctx context.Context, _ *godog.Scenario) (context.Context, error) {
		*s = scenarioState{}
		emailer().reset()
		return ctx, nil
	})
	sc.Step(`^the Emailer is running$`, theEmailerIsRunning)
	sc.Step(`^DontForget is reading the suggestions topic$`, s.dontForgetIsReadingTheSuggestionsTopic)
	sc.Step(`^a suggestion is published to the topic$`, s.aSuggestionIsPublishedToTheTopic)
	sc.Step(`^the Emailer receives the email$`, s.theEmailerReceivesTheEmail)
	sc.After(func(ctx context.Context, _ *godog.Scenario, _ error) (context.Context, error) {
		if s.app != nil {
			s.app.Stop()
		}
		return ctx, nil
	})
}

func theEmailerIsRunning() error {
	return nil
}

func (s *scenarioState) dontForgetIsReadingTheSuggestionsTopic() error {
	s.topic = topicBase + "-" + fmt.Sprint(time.Now().UnixNano())
	if err := createTopic(s.topic); err != nil {
		return err
	}
	app, err := dontforget.Start(context.Background(), dontforget.Config{
		Brokers:  kafkaBrokers(),
		Topic:    s.topic,
		Group:    consumerGroup,
		Registry: registry.New(registryURL()),
		Mailer:   dontforget.NewEmailerClient(emailerURL()),
		
	})
	if err != nil {
		return err
	}
	s.app = app
	return nil
}

func (s *scenarioState) aSuggestionIsPublishedToTheTopic() error {
	schemaID, err := registry.New(registryURL()).Register(context.Background(), s.topic+"-value", suggestionSchema())
	if err != nil {
		return err
	}
	value, err := registry.New(registryURL()).Encode(context.Background(), schemaID, sampleSuggestion)
	if err != nil {
		return err
	}
	return produce(s.topic, value)
}

func (s *scenarioState) theEmailerReceivesTheEmail() error {
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		for _, email := range emailer().Received() {
			if email == expectedEmail {
				return nil
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	return fmt.Errorf("the Emailer was not called for the suggestion")
}

// suggestionSchema reads the Avro schema of the suggestion message.
func suggestionSchema() string {
	data, err := os.ReadFile("resources/dont_forget_message.avsc")
	if err != nil {
		panic(err)
	}
	return string(data)
}

// createTopic creates one topic with a single partition.
func createTopic(topic string) error {
	admin, err := sarama.NewClusterAdmin(kafkaBrokers(), sarama.NewConfig())
	if err != nil {
		return err
	}
	defer admin.Close()
	return admin.CreateTopic(topic, &sarama.TopicDetail{NumPartitions: 1, ReplicationFactor: 1}, false)
}

// produce writes one message, and waits for the broker to acknowledge it.
func produce(topic string, value []byte) error {
	cfg := sarama.NewConfig()
	cfg.Producer.RequiredAcks = sarama.WaitForAll
	cfg.Producer.Return.Successes = true
	producer, err := sarama.NewSyncProducer(kafkaBrokers(), cfg)
	if err != nil {
		return err
	}
	defer producer.Close()
	_, _, err = producer.SendMessage(&sarama.ProducerMessage{Topic: topic, Value: sarama.ByteEncoder(value)})
	return err
}
