package dontforget_test

import (
	"testing"

	"github.com/cucumber/godog"
)

// TestEmailBookSuggestions runs the Gherkin scenarios in features/.
func TestEmailBookSuggestions(t *testing.T) {
	suite := godog.TestSuite{
		Name:                "email-book-suggestions",
		ScenarioInitializer: initializeScenario,
		Options: &godog.Options{
			Format:   "pretty",
			Paths:    []string{"../features"},
			Strict:   true,
			TestingT: t,
		},
	}
	if suite.Run() != 0 {
		t.Fatal("the DontForget scenarios failed")
	}
}
